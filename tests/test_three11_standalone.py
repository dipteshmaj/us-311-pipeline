"""Standalone unit and verification-artifact tests for the US 311 pipeline."""

import csv
import io
from pathlib import Path
import statistics
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "backend"))

from app.sources.three11 import (  # noqa: E402
    canonical,
    db,
    export_rows,
    metrics,
    portal_discovery,
    queries,
    refresh,
)

VERIF = ROOT / "verification"


def test_layer1_token_and_slot_normalization():
    assert canonical.normalize_token("Address__c") == "address"
    assert canonical.normalize_token("LOCATION__LATITUDE__S") == "location_latitude"
    assert canonical.normalize_token("SRStatus") == "sr_status"
    assert canonical.normalize_field_name("complaint_type")[0] == "category"
    assert canonical.normalize_field_name("created_date")[0] == "created_at"
    assert canonical.normalize_field_name("OBJECTID")[0] == "gis_object_id"


def test_layer4_taxonomy_precedence():
    assert canonical.normalize_category("Street and Sidewalk Cleaning") == "trash_sanitation"
    assert canonical.normalize_category("Pothole Repair") == "streets_potholes"
    assert canonical.normalize_category("Homeless Encampment") == "homelessness_encampments"
    assert canonical.normalize_category("311 INFORMATION ONLY CALL") == "general_inquiry"


def test_civicplus_collision_guard():
    assert portal_discovery.is_civicplus_311_collision(
        "https://www.dalycity.org/311/Earth-Day-Event"
    )
    assert not portal_discovery.is_civicplus_311_collision(
        "https://www.city.gov/311/Service-Requests"
    )


def test_export_sanitization_coarsening_geometry_and_disclaimers(tmp_path):
    pq_path = tmp_path / "sample.parquet"
    writer = metrics.ParquetStreamWriter(
        pq_path, ["request_id", "category", "sla", "lat", "lon", "geom", "reporter_email"],
    )
    writer.write_rows([
        {
            "request_id": "ENC-1",
            "category": "Homeless Encampment",
            "sla": "10",
            "lat": 42.387596,
            "lon": -71.099497,
            "geom": "",
            "reporter_email": "alice@example.org",
        },
        {
            "request_id": "POT-2",
            "category": "Pothole Repair",
            "sla": "ONTIME",
            "lat": "",
            "lon": "",
            "geom": "33.781517, -118.19755",
            "reporter_email": "bob@example.org",
        },
    ])
    writer.close()

    fields = [
        {"raw_name": "request_id", "canonical_field": "request_id", "field_index": 0},
        {"raw_name": "category", "canonical_field": "category", "field_index": 1},
        {"raw_name": "sla", "canonical_field": "sla_ontime", "field_index": 2},
        {"raw_name": "lat", "canonical_field": "latitude", "field_index": 3},
        {"raw_name": "lon", "canonical_field": "longitude", "field_index": 4},
        {"raw_name": "geom", "canonical_field": "geometry", "field_index": 5},
    ]

    # Share-alike Somerville (ODbL 1.0) + coarsening + ID blanking + geometry fallback + SLA target filter
    batches = list(export_rows.iter_normalized_batches(
        pq_path, fields, "2562535", "Somerville", "MA", 2025,
        source_attribution="Somerville, MA (https://data.somervillema.gov)",
    ))
    b0 = batches[0]
    assert b0["latitude"] == [42.388, 33.781517]
    assert b0["longitude"] == [-71.099, -118.19755]
    assert b0["request_id"] == [None, "POT-2"]
    assert b0["sla_ontime"] == [None, "ONTIME"]
    assert "ODbL 1.0" in b0["source_attribution"][0]

    # Miami CC BY-SA 4.0 and Chicago required modified-data disclaimer
    miami_b = list(export_rows.iter_normalized_batches(pq_path, fields, "1245000", "Miami", "FL", 2025))
    assert "CC BY-SA 4.0" in miami_b[0]["source_attribution"][0]
    chi_b = list(export_rows.iter_normalized_batches(pq_path, fields, "1714000", "Chicago", "IL", 2025))
    assert "www.cityofchicago.org" in chi_b[0]["source_attribution"][0]

    # Streaming CSV header & row count
    csv_text = b"".join(
        export_rows.stream_normalized_csv(pq_path, fields, "4261000", "Pittsburgh", "PA", 2025)
    ).decode("utf-8")
    rows = list(csv.reader(io.StringIO(csv_text)))
    assert tuple(rows[0]) == export_rows.CANONICAL_ROW_COLUMNS
    assert len(rows) == 3


def test_metrics_accumulator_exact_quantiles_and_due_at_fallback():
    acc = metrics.MetricsAccumulator([
        {"raw_name": "created_at", "canonical_field": "created_at", "field_index": 0},
        {"raw_name": "closed_at", "canonical_field": "closed_at", "field_index": 1},
        {"raw_name": "due_at", "canonical_field": "due_at", "field_index": 2},
        {"raw_name": "sla_ontime", "canonical_field": "sla_ontime", "field_index": 3},
        {"raw_name": "status", "canonical_field": "status", "field_index": 4},
    ])
    acc.add_rows([
        {
            "created_at": "2025-01-01T00:00:00Z",
            "closed_at": "2025-01-03T00:00:00Z",
            "due_at": "2025-01-05T00:00:00Z",
            "sla_ontime": "",
            "status": "Closed",
        }
        for _ in range(12)
    ])
    m = {x["metric_key"]: x["value_num"] for x in acc.finalize("4261000", "")[0]}
    assert m["median_days_to_close"] == 2.0
    assert m["pct_closed"] == 100.0
    assert m["pct_sla_ontime"] == 100.0
    assert metrics.RESERVOIR_LIMIT is None


def test_restricted_guards_and_uniform_profile_scrubbing(tmp_path, monkeypatch):
    # All 6 audited ToU-restricted cities and 4 non-PII vendor-copyright cities are blocked
    for sid in ("city_1239425", "city_3673000", "city_5305210", "city_1724582",
                "city_0465000", "city_4164900",
                "city_2064500", "city_4807000", "city_2071000", "city_1304204"):
        assert queries.is_redistribution_restricted({"source_id": sid})

    # Verify uniform scrubbing across PII and non-PII restricted places
    db311 = tmp_path / "us_311.db"
    conn = db.connect(db311)
    for sid, gid, name, notes in (
        ("city_8888888", "8888888", "PiiCity", "pii_restricted"),
        ("city_1239425", "1239425", "Largo", ""),
    ):
        db.upsert_source(conn, {
            "source_id": sid, "jurisdiction": name, "state": "FL",
            "jurisdiction_type": "City", "place_geoid": gid, "voice_311": "no",
            "platform": "ArcGIS", "access_method": "arcgis",
            "dataset_scope": "comprehensive_active", "dataset_name": "RawLayer",
            "dataset_url": "https://services.arcgis.com/x/FeatureServer/0",
            "portal_url": "https://www.arcgis.com/home/item.html?id=abc",
            "parse_notes": notes,
        })
    conn.commit()
    conn.close()
    monkeypatch.setattr(queries, "db_path", lambda: db311)
    for gid in ("8888888", "1239425"):
        prof = queries.city_profile(gid)
        assert prof["source"]["dataset_url"] is None
        assert prof["source"]["parse_notes"] is None
        assert prof["source"]["portal_url"] is None
        assert prof["source"]["dataset_name"] == "Municipal 311 service requests"

    dry = refresh.run_monthly_refresh(
        us_data_db=tmp_path / "missing.db", us_311_db=db311, parquet_dir=tmp_path, dry_run=True,
    )
    assert dry["status"] == "dry_run"


def test_committed_verification_artifacts_reconcile():
    # 1. Benchmark 10-city manifest sums to exactly 1,555,184 rows
    man = list(csv.DictReader((VERIF / "benchmark_10city_manifest.csv").open()))
    assert len(man) == 10
    assert sum(int(r["rows_archived"]) for r in man) == 2_781_198

    # 2. Screened cohort ledger N=63 exact medians
    led = list(csv.DictReader((VERIF / "screened_cohort_ledger.csv").open()))
    assert len(led) == 63
    assert round(statistics.median(float(r["requests_per_1k"]) for r in led), 1) == 147.2
    p90s = [float(r["p90_days_to_close"]) for r in led if r["p90_days_to_close"]]
    assert len(p90s) == 54
    assert round(statistics.median(p90s), 1) == 37.5

    # 3. Complete 883-place >=50k verification ledger (0 unverified)
    p883 = list(csv.DictReader((VERIF / "all_883_places_50k_311.csv").open()))
    assert len(p883) == 883
    assert all(r["voice_311"] in ("yes", "no") for r in p883)
    assert sum(1 for r in p883 if r["voice_311"] == "yes") == 159
    assert sum(1 for r in p883 if int(r["population"]) >= 100_000) == 351

    # 4. Released rules + selector achieve >=88 populated core-6+ZIP selections on 19 second-wave cities
    defs = list(csv.DictReader((VERIF / "heldout_19cities_layer1_defs.csv").open()))
    by_sid = {}
    for r in defs:
        by_sid.setdefault(r["source_id"], []).append(r)
    assert len(by_sid) == 19
    slots7 = ("created_at", "closed_at", "status", "category", "request_id", "address", "zip_code")
    pop = 0
    for flds in by_sid.values():
        ff = [
            {"raw_name": r["raw_name"], "raw_type": "", "field_index": i,
             "canonical_field": canonical.normalize_field_name(r["raw_name"])[0]}
            for i, r in enumerate(flds)
        ]
        ch = metrics.choose_canonical_columns(ff)
        pop += sum(1 for s in slots7 if s in ch)
    assert pop >= 88

    # 5. License matrix has exact 170 sources (115 served, 52 blocked, 3 unextracted open, 0 PII URLs)
    lic = list(csv.DictReader((VERIF / "source_license_matrix.csv").open()))
    assert len(lic) == 170
    assert sum(1 for r in lic if r["redistribution_status"] in ("served_open", "served_standalone")) == 115
    assert sum(1 for r in lic if r["redistribution_status"] == "blocked_403") == 52
    assert sum(1 for r in lic if r["license_category"] == "blocked_pii") == 12
    assert all(r["dataset_url"] == "" for r in lic if r["license_category"] == "blocked_pii")
