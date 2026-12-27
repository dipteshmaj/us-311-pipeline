"""Tests for 311 categories, dates, one-year files and private exports."""

from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.sources.three11 import (  # noqa: E402
    canonical, county_queries, db, export_rows, metrics, queries, refresh,
    year_files,
)


def test_categories_match_whole_words_and_put_the_subject_first():
    expected = {
        "Noise - Street/Sidewalk": "noise",
        "PLUMBING": "housing_buildings",
        "WW - Meter Exchange": "water_sewer_drainage",
        "Water/Wastewater Line Locate - 311": "water_sewer_drainage",
        "Code Compliance Certificate of Use": "housing_buildings",
        "Sign Repair Request - All Other Signs": "streetlights_signals",
        "Sign needs attention": "streetlights_signals",
        "Illegal Sign": "other_unclassified",
        "Taxi Complaint": "other_unclassified",
        "Abandoned Bicycle": "parking_vehicles",
        "Homeless Camp - Trash": "homelessness_encampments",
        "Snow - Uncleared Sidewalk Complaint": "snow_weather",
        "Animal in a Park": "animals_pests",
        "Pot Hole - Hazardous": "streets_potholes",
        "SW-HGW": "trees_parks",
        "WATER LEAK": "housing_buildings",
        "Water Leak": "water_sewer_drainage",
    }
    got = {label: canonical.normalize_category(label) for label in expected}
    assert got == expected


def test_timestamp_parser_reads_short_offsets_and_portal_text_formats():
    parse = metrics.parse_timestamp
    assert str(parse("2025-01-14 19:29:43+00")) == "2025-01-14 19:29:43"
    assert str(parse("2025-01-14")) == "2025-01-14 00:00:00"
    assert str(parse("01-14-2025")) == "2025-01-14 00:00:00"
    assert str(parse("01/14/2025 - 11:19AM")) == "2025-01-14 11:19:00"
    assert str(parse("7/24/2026, 5:18:39\u202fAM")) == "2026-07-24 05:18:39"
    assert str(parse("November 10, 2026 at 12:15 AM")) == "2026-11-10 00:15:00"


def test_closing_date_without_a_time_counts_as_same_day():
    parse = metrics.parse_timestamp
    created = parse("2025-12-21 07:39:00")
    assert metrics.days_between(created, parse("2025-12-21")) == 0.0
    assert metrics.days_between(created, parse("2025-12-20")) < 0.0
    assert metrics.days_between(created, parse("2025-12-21 03:00:00")) < 0.0


def test_bare_name_is_dropped_only_beside_other_contact_columns(tmp_path):
    def stored(name, **row):
        path = _write_rows(tmp_path / name, [row])
        return metrics.pq.read_schema(str(path)).names

    assert stored("a.parquet", Name="Jane Doe", Phone="555", type="Mosquito") == ["type"]
    assert stored("b.parquet", Name="Main St", type="Pothole") == ["Name", "type"]


def _write_rows(path, rows):
    writer = metrics.ParquetStreamWriter(path, list(rows[0]))
    writer.write_rows(rows)
    writer.close()
    return path


def _fields(*names):
    return [
        {"raw_name": n, "canonical_field": canonical.normalize_field_name(n)[0],
         "field_index": i}
        for i, n in enumerate(names)
    ]


def test_split_year_is_joined_by_slot_without_repeats(tmp_path):
    new = _write_rows(tmp_path / "new.parquet", [
        {"casenumber": "9", "createddate": "2025-05-01", "origin": "App"},
        {"casenumber": "8", "createddate": "2026-01-02", "origin": "App"},
    ])
    old = _write_rows(tmp_path / "old.parquet", [
        {"srnumber": "1", "createddate": "2025-01-05", "owner": "BOS"},
        {"srnumber": "9", "createddate": "2025-05-01", "owner": "BOS"},
        {"srnumber": "2", "createddate": "2024-12-31", "owner": "BOS"},
    ])
    out = tmp_path / "joined.parquet"
    rows = year_files.write_year([
        (new, _fields("casenumber", "createddate", "origin")),
        (old, _fields("srnumber", "createddate", "owner")),
    ], 2025, out)
    assert rows == 2
    assert metrics.pq.read_table(str(out)).to_pylist() == [
        {"casenumber": "9", "createddate": "2025-05-01", "origin": "App",
         "owner": None},
        {"casenumber": "1", "createddate": "2025-01-05", "origin": None,
         "owner": "BOS"},
    ]


def test_mixed_year_file_is_split_but_undated_file_is_kept_whole(tmp_path):
    fields = _fields("id", "date_opened", "reporter_display")
    path = tmp_path / "city_1_2025.parquet"
    metrics.pq.write_table(metrics.pa.table({
        "id": [str(i) for i in range(90)],
        "date_opened": ["2019-03-01"] * 40 + ["2025-03-01"] * 40 + ["2016-03-01"] * 10,
        "reporter_display": ["Jane Doe"] * 90,
    }), str(path))
    results = refresh._recompute_file(path, fields, 2025, set())  # pylint: disable=protected-access
    assert [(year, acc.total_rows) for year, _, acc in results] == [(2019, 40), (2025, 40)]
    whole = tmp_path / "whole_tables" / path.name
    assert metrics.pq.read_table(str(whole)).num_rows == 90
    for file in (whole, *(out for _, out, _ in results)):
        assert "reporter_display" not in metrics.pq.read_schema(str(file)).names

    undated = _write_rows(tmp_path / "city_2_2025.parquet", [{"id": "1", "type": "x"}])
    assert not year_files.holds_other_years(
        year_files.years_in_file(undated, _fields("id", "type")), 2025)


def test_comparison_group_rejects_lopsided_years():
    def in_group(**vals):
        return queries._is_benchmark_cohort(  # pylint: disable=protected-access
            "comprehensive_active", "Full", 9000, 9000, vals)

    assert in_group(months_covered=12, top3_month_share=43.2) == 1
    assert in_group(months_covered=12, top3_month_share=89.9) == 0
    assert in_group(months_covered=9, top3_month_share=40.0) == 0
    assert in_group(months_covered=12) == 0


def test_export_hides_time_and_place_of_sensitive_rows(tmp_path):
    names = ("unique_key", "created_date", "closed_date", "complaint_type",
             "agency_name", "latitude", "longitude")
    housing = "Department of Housing Preservation and Development"
    rows = [
        ("1", "2025-01-14T10:01:02", "2025-01-16T22:01:02", "ELECTRIC",
         housing, "40.712345", "-73.987654"),
        ("2", "2025-01-14T10:01:02", "2025-01-16T22:01:02", "Pothole",
         "DOT", "40.712345", "-73.987654"),
    ]
    path = _write_rows(tmp_path / "x.parquet", [dict(zip(names, r)) for r in rows])
    batch = next(export_rows.iter_normalized_batches(
        path, _fields(*names), "3651000", "New York", "NY", 2025))
    cols = ("request_id", "created_at", "closed_at", "days_to_close", "latitude")
    assert [batch[c][0] for c in cols] == [None, "2025-01-14", "2025-01-16", 2.0, 40.712]
    assert [batch[c][1] for c in cols] == [
        "2", "2025-01-14T10:01:02", "2025-01-16T22:01:02", 2.5, 40.712345]


@pytest.mark.parametrize("published, exported", [
    ("2025-01-14T10:01:02.000Z", "2025-01-14T10:01:02"),
    ("2025-01-14 10:01:02+00", "2025-01-14T10:01:02"),
    ("01/14/2025 10:01:02 PM", "2025-01-14T22:01:02"),
    ("2025-01-14T00:00:00Z", "2025-01-14T00:00:00"),
    ("1736812800000", "2025-01-14T00:00:00"),
    ("2025-01-14", "2025-01-14"),
    ("1/14/2025", "2025-01-14"),
])
def test_export_adds_no_time_zone_and_no_midnight(tmp_path, published, exported):
    path = _write_rows(tmp_path / "x.parquet", [
        {"id": "1", "created_date": published, "due_date": published, "type": "Pothole"}])
    batch = next(export_rows.iter_normalized_batches(
        path, _fields("id", "created_date", "due_date", "type"), "1", "A", "OH", 2025))
    assert (batch["created_at"], batch["due_at"]) == ([exported], [exported])


def _metrics(geoid, months=12, **values):
    """Rows for `city_metrics_311`; an archive without dates has no months."""
    return [
        {"place_geoid": geoid, "metric_key": key, "value_num": float(value),
         "metric_scope": "common", "metric_label": key}
        for key, value in {"months_covered": months, **values}.items() if value]


def test_county_table_hides_figures_of_restricted_counties(tmp_path, monkeypatch):
    conn = db.connect(tmp_path / "us_311.db")
    for fips, name in (("00001", "SeeClickFix Requests"), ("00002", "311")):
        sid = f"county_{fips}"
        db.upsert_source(conn, {
            "source_id": sid, "jurisdiction": sid, "state": "OH",
            "jurisdiction_type": "County", "county_fips": fips,
            "platform": "ArcGIS", "access_method": "arcgis",
            "dataset_scope": "comprehensive_active", "dataset_name": name,
            "dataset_url": "https://data.gov/311"})
        db.upsert_archive(conn, {
            "source_id": sid, "table_key": "main", "year": 2025,
            "rows_archived": 7, "total_year_rows": 7, "is_complete_year": 1,
            "extract_status": "ok"})
        db.replace_city_metrics(
            conn, sid, 2025, _metrics(f"county:{fips}", total_requests=7))
    conn.commit()
    conn.close()
    monkeypatch.setenv("US_311_DB_PATH", str(tmp_path / "us_311.db"))
    columns, rows = county_queries.county_export_columns()
    at = columns.index("three11_total_requests")
    assert (rows["00001"][0], rows["00001"][1], rows["00001"][at]) == (
        "comprehensive_active_restricted", None, None)
    assert (rows["00002"][1], rows["00002"][at]) == (2025, 7.0)


def test_a_bare_name_beside_a_phone_is_never_a_top_value():
    for names, shown in ((("Name", "Phone", "Type"), None), (("Name", "Type"), "Jane Doe")):
        acc = metrics.MetricsAccumulator(_fields(*names))
        acc.add_rows([dict(zip(names, ("Jane Doe", "555", "Noise")))] * 30)
        top = {p["raw_name"]: p["top_values"] for p in acc.finalize("1", "")[2]}["Name"]
        assert (top[0]["value"] if top else None) == shown
