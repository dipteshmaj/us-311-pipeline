"""Tests for the US 311 pipeline and its verification files."""

from collections import Counter
import csv
import json
import math
from pathlib import Path
from statistics import median
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "backend"), str(ROOT / "scripts")]

from app.sources.three11 import (  # noqa: E402
    canonical, db, export_rows, metrics, portal_discovery, private_rules,
    queries, restrictions,
)

import replay_downloads  # noqa: E402
import request_clocks  # noqa: E402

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
    text = b"".join(export_rows.stream_csv([{
        "parquet_path": path, "fields": fields, "place_geoid": "2562535",
        "city": "Somerville", "state": "MA", "year": 2025}])).decode("utf-8")
    rows = list(csv.reader(text.splitlines()))
    assert tuple(rows[0]) == export_rows.CANONICAL_ROW_COLUMNS
    assert len(rows) == 3


def test_replay_script_rebuilds_metrics_from_a_download(tmp_path, capsys, monkeypatch):
    names = ("unique_key", "created_date", "closed_date", "due_date", "status",
             "complaint_type", "open_data_channel_type", "latitude", "longitude")
    rows = [
        (str(i), "2025-03-01T08:00:00", f"2025-03-{1 + i:02d}T08:00:00",
         "2025-03-06T08:00:00", "Closed", "Pothole",
         "ONLINE" if i % 2 else "PHONE", "40.71", "-73.98")
        for i in range(1, 11)
    ] + [
        (str(i), "2025-03-01T08:00:00", None, None, "Open", "Pothole",
         "OTHER", None, None) for i in (11, 12)
    ]
    raw = tmp_path / "raw.parquet"
    writer = metrics.ParquetStreamWriter(raw, list(names))
    writer.write_rows([dict(zip(names, r)) for r in rows])
    writer.close()
    fields = [
        {"raw_name": n, "canonical_field": canonical.normalize_field_name(n)[0],
         "field_index": i} for i, n in enumerate(names)
    ]
    spec = {"parquet_path": raw, "fields": fields, "place_geoid": "3651000",
            "city": "New York", "state": "NY"}
    download = tmp_path / "download.parquet"
    download.write_bytes(b"".join(export_rows.stream_parquet(
        [spec | {"year": 2025}, spec | {"year": 2024}])))

    # Only the 2025 rows count; ten requests closed after 1 to 10 days.
    found = replay_downloads.read_cities([download])["3651000"].metrics(4000)
    assert {k: round(v, 2) for k, v in found.items()} == {
        "rows_archived": 12, "requests_per_1k": 3.0, "pct_closed": 83.33,
        "median_days_to_close": 5.5, "p90_days_to_close": 10.0,
        "pct_closed_30d": 83.33, "pct_closed_90d": 83.33,
        "pct_geocoded": 83.33, "pct_digital_channel": 50.0,
        "pct_sla_ontime": 50.0, "cat_taxonomy_coverage": 100.0,
        "distinct_categories": 1, "net_non_inquiry_per_1k": 3.0,
    }
    monkeypatch.setattr(sys, "argv", [
        "replay", str(FILES / "screened_cohort_ledger.csv"), str(download)])
    replay_downloads.main()
    assert "1 of 48 downloadable cohort cities" in capsys.readouterr().out


def test_the_hours_of_the_requests_tell_the_clock(tmp_path, capsys, monkeypatch):
    # This city moves from local time to UTC in May. Its crews' nightly batch
    # and the dates without a time say nothing about the clock.
    usual = [round(20 * math.exp(share)) for share in request_clocks.USUAL_DAY]
    rows = [
        (f"2025-{month:02d}-10T{(hour + 4 * (month > 4)) % 24:02d}:30:00", "phone")
        for month in range(1, 9) for hour, n in enumerate(usual) for _ in range(n)
    ] + [("2025-02-10T03:30:00", "internal")] * 5000 + [("2025-03-10", None)] * 5000
    path = tmp_path / "download.parquet"
    metrics.pq.write_table(metrics.pa.table({
        "place_geoid": ["3651000"] * len(rows), "city": ["New York"] * len(rows),
        "state": ["NY"] * len(rows), "created_at": [r[0] for r in rows],
        "canonical_channel": [r[1] for r in rows]}), path)
    monkeypatch.setattr(sys, "argv", ["clocks", str(path)])
    request_clocks.main()
    found = [line.split(",")[3:] for line in capsys.readouterr().out.splitlines()[1:]]
    assert found == [
        ["2025-01", "2025-04", str(4 * sum(usual)), "local"],
        ["2025-05", "2025-08", str(4 * sum(usual)), "UTC"]]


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
    assert (len(ledger), sum(r["publicly_replayable"] == "1" for r in ledger)) == (67, 48)
    for key, count, value in (
        ("requests_per_1k", 67, 184.5), ("pct_closed", 59, 97.6),
        ("pct_closed_30d", 58, 84.6), ("median_days_to_close", 58, 3.0),
        ("p90_days_to_close", 58, 34.9),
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
    assert sum(int(r["changed_transitions"]) > 0 for r in drift) == 15
    assert sum(int(r["transitions"]) for r in drift) == 155
    manifest = read("benchmark_10city_manifest.csv")
    assert sum(int(r["rows_archived"]) for r in manifest) == 2_869_722


def test_restricted_feeds_carry_no_detail():
    rows = read("source_license_matrix.csv")
    status = Counter(r["redistribution_status"] for r in rows)
    assert status == {
        "served": 112, "served_standalone": 4, "not_extracted": 3, "blocked": 50}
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
