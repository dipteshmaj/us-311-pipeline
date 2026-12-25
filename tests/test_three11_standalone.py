"""Tests for the US 311 pipeline and its verification files."""

from collections import Counter
import csv
import json
from pathlib import Path
from statistics import median
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.sources.three11 import (  # noqa: E402
    canonical, db, export_rows, metrics, portal_discovery, private_rules,
    queries, restrictions,
)

FILES = ROOT / "verification"
ROW_LEVEL = ("comprehensive_active", "comprehensive_archived", "partial_subset")


def read(name):
    with open(FILES / name, encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_column_names_map_to_standard_fields():
    assert canonical.normalize_token("Address__c") == "address"
    assert canonical.normalize_token("LOCATION__LATITUDE__S") == "location_latitude"
    assert canonical.normalize_token("SRStatus") == "sr_status"
    assert canonical.normalize_field_name("complaint_type")[0] == "category"
    assert canonical.normalize_field_name("created_date")[0] == "created_at"
    assert canonical.normalize_field_name("OBJECTID")[0] == "gis_object_id"


def test_numbered_civicplus_pages_are_not_311_portals():
    collides = portal_discovery.is_civicplus_311_collision
    assert collides("https://www.dalycity.org/311/Earth-Day-Event")
    assert not collides("https://www.city.gov/311/Service-Requests")


def test_downloads_drop_contacts_and_coarsen_sensitive_rows(tmp_path):
    path = tmp_path / "sample.parquet"
    names = ["request_id", "category", "lat", "lon", "reporter_email"]
    writer = metrics.ParquetStreamWriter(path, names)
    writer.write_rows([
        dict(zip(names, r)) for r in (
            ("ENC-1", "Homeless Encampment", 42.387596, -71.099497, "a@b.org"),
            ("POT-2", "Pothole Repair", 33.781517, -118.19755, "c@d.org"),
        )
    ])
    writer.close()
    assert "reporter_email" not in metrics.pq.read_schema(str(path)).names
    fields = [
        {"raw_name": n, "canonical_field": canonical.normalize_field_name(n)[0],
         "field_index": i} for i, n in enumerate(names)
    ]
    batch = next(export_rows.iter_normalized_batches(
        path, fields, "2562535", "Somerville", "MA", 2025))
    assert batch["request_id"] == [None, "POT-2"]
    assert batch["latitude"] == [42.388, 33.781517]
    assert "ODbL 1.0" in batch["source_attribution"][0]
    text = b"".join(export_rows.stream_normalized_csv(
        path, fields, "2562535", "Somerville", "MA", 2025)).decode("utf-8")
    rows = list(csv.reader(text.splitlines()))
    assert tuple(rows[0]) == export_rows.CANONICAL_ROW_COLUMNS
    assert len(rows) == 3


def test_every_restricted_feed_looks_the_same(tmp_path, monkeypatch):
    monkeypatch.setattr(
        private_rules, "BLOCKED_SOURCE_IDS", frozenset({"city_1111111"}))
    path = tmp_path / "us_311.db"
    conn = db.connect(path)
    for gid, notes in (("1111111", ""), ("2222222", "pii_restricted")):
        db.upsert_source(conn, {
            "source_id": f"city_{gid}", "jurisdiction": "Town", "state": "FL",
            "jurisdiction_type": "City", "place_geoid": gid, "voice_311": "no",
            "platform": "ArcGIS", "access_method": "arcgis",
            "dataset_scope": "comprehensive_active", "dataset_name": "RawLayer",
            "dataset_url": "https://services.arcgis.com/x/FeatureServer/0",
            "portal_url": "https://www.arcgis.com/home/item.html?id=abc",
            "parse_notes": notes,
        })
    conn.commit()
    conn.close()
    monkeypatch.setattr(queries, "db_path", lambda: path)
    shown = [queries.city_profile(g)["source"] for g in ("1111111", "2222222")]
    for source in shown:
        assert source["dataset_url"] is None
        assert source["parse_notes"] is None
        assert source["portal_url"] is None
        assert source["dataset_name"] == "Municipal 311 service requests"
    assert restrictions.is_redistribution_restricted({"source_id": "city_1111111"})
    assert not restrictions.is_redistribution_restricted({"source_id": "city_3333333"})


def test_files_match_the_paper():
    ledger = read("screened_cohort_ledger.csv")
    assert (len(ledger), sum(r["publicly_replayable"] == "1" for r in ledger)) == (65, 46)
    for key, count, value in (
        ("requests_per_1k", 65, 169.5), ("pct_closed", 56, 97.8),
        ("pct_closed_30d", 56, 84.6), ("median_days_to_close", 56, 3.0),
        ("p90_days_to_close", 56, 34.9),
    ):
        vals = [float(r[key]) for r in ledger if r[key]]
        assert (len(vals), round(median(vals), 1)) == (count, value)

    places = read("all_883_places_50k_311.csv")
    assert len(places) == 883
    assert sum(r["dataset_scope"] in ROW_LEVEL for r in places) == 145
    assert sum(r["voice_311"] == "yes" for r in places) == 159
    assert sum(int(r["requests_last_90_days_at_least"]) > 0
               for r in read("seeclickfix_api_coverage.csv")) == 137

    drift = read("schema_drift_series.csv")
    assert len(drift) == 21
    assert sum(int(r["changed_transitions"]) > 0 for r in drift) == 14
    assert sum(int(r["transitions"]) for r in drift) == 154
    manifest = read("benchmark_10city_manifest.csv")
    assert sum(int(r["rows_archived"]) for r in manifest) == 2_865_593


def test_restricted_feeds_carry_no_detail():
    rows = read("source_license_matrix.csv")
    status = Counter(r["redistribution_status"] for r in rows)
    assert status == {
        "served": 111, "served_standalone": 4, "not_extracted": 4, "blocked": 50}
    hidden = rows[-50:]
    assert [r["source_id"] for r in hidden] == [
        f"restricted_{i:02d}" for i in range(1, 51)]
    for row in hidden:
        assert set(row.values()) == {row["source_id"], "blocked", ""}

    named = {r["source_id"] for r in rows[:-50]}
    catalog = json.loads(
        (ROOT / "backend/app/sources/three11/catalog_sources.json")
        .read_text(encoding="utf-8"))
    assert {s["source_id"] for s in catalog} == named
    for row in read("all_883_places_50k_311.csv"):
        if row["dataset_scope"] in ROW_LEVEL:
            is_open = f"city_{row['place_geoid']}" in named
            assert (row["dataset_url"] != "restricted") == is_open
