"""
Read-only query layer over `us_311.db` for the US Data Portal API:
  - Common normalized cross-city 311 metrics for Map -> Cities, Browse -> Cities,
    and per-city CSV exports.
  - Exhaustive per-city 311 profiles (source metadata, common metrics with
    national percentiles, raw/canonical complaint categories, multi-year
    schema drift tables, and EVERY raw column—both common and city-unique—with
    empirical fill rates and observed values) for `/api/profile/city/{geoid}`.
"""

import bisect
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3

from . import db, metrics
from .restrictions import (
    PII_FIELD_TOKENS, is_redistribution_restricted, is_unsafe_pii_url,
)

_ADDRESS_LIKE_RE = re.compile(
    r"(\b\d{6,}\b|\b\d{2,}\s+[a-z0-9.\-]+\s+"
    r"(st|street|ave|avenue|rd|road|blvd|boulevard|dr|drive|ln|lane|"
    r"ct|court|way|pl|place|pkwy|parkway|cir|circle|ter|terrace)\b)",
    re.I,
)


def _is_safe_public_category(label: str, count: int) -> bool:
    """Suppress singleton or address/case-ID-bearing strings on public pages."""
    if not label or count < 2:
        return False
    return not _ADDRESS_LIKE_RE.search(label)


# Canonical 311 metrics exposed on Map -> Cities, Browse -> Cities, and CSV.
# (id_suffix, metric_key, label, format, unit, palette, decimals, description)
MAP_311_METRICS = (
    ("total_requests", "total_requests", "311 service requests (annual)",
     "count", "requests", "heat", 0,
     "Total 311 service requests in the city's latest extracted annual dataset."),
    ("requests_per_1k", "requests_per_1k", "311 requests per 1,000 residents",
     "decimal", "per 1k", "heat", 1,
     "Annual 311 service requests per 1,000 residents (2024 ACS population)."),
    ("pct_closed", "pct_closed", "311 requests closed",
     "percent", "", "greens", 1,
     "Share of 311 service requests marked closed, completed, or resolved."),
    ("median_days_to_close", "median_days_to_close",
     "311 median days to close", "decimal", "days", "reds", 1,
     "Median calendar days between request creation and closure."),
    ("p90_days_to_close", "p90_days_to_close",
     "311 90th-percentile days to close", "decimal", "days", "reds", 1,
     "90th-percentile calendar days between request creation and closure."),
    ("pct_sla_ontime", "pct_sla_ontime", "311 closed within SLA target",
     "percent", "", "greens", 1,
     "Share of closed requests meeting the city's published SLA target."),
    ("pct_geocoded", "pct_geocoded", "311 requests geocoded",
     "percent", "", "teal", 1,
     "Share of 311 requests with valid US latitude/longitude coordinates."),
    ("pct_with_zip", "pct_with_zip", "311 requests with ZIP code",
     "percent", "", "blues", 1,
     "Share of 311 requests containing a populated 5-digit ZIP code."),
    ("pct_with_photo", "pct_with_photo", "311 requests with resident photo",
     "percent", "", "purples", 1,
     "Share of 311 requests including a resident-uploaded photo or media URL."),
    ("pct_digital_channel", "pct_digital_channel",
     "311 submitted via mobile app or web", "percent", "", "teal", 1,
     "Share of requests submitted digitally (app/web) vs. phone or walk-in."),
    ("distinct_categories", "distinct_categories",
     "311 distinct complaint categories", "count", "types", "purples", 0,
     "Number of distinct raw complaint/request categories published by the city."),
    ("cat_share_trash_sanitation", "cat_share_trash_sanitation",
     "311 share: Trash, Dumping & Sanitation", "percent", "", "oranges", 1,
     "Share of 311 requests about garbage, recycling, dumping, or sanitation."),
    ("cat_share_streets_potholes", "cat_share_streets_potholes",
     "311 share: Streets, Potholes & Sidewalks", "percent", "",
     "yellow_brown", 1,
     "Share of 311 requests about potholes, road repair, sidewalks, or curbs."),
    ("cat_share_parking_vehicles", "cat_share_parking_vehicles",
     "311 share: Parking & Abandoned Vehicles", "percent", "", "blues", 1,
     "Share of 311 requests about illegal parking, towing, or abandoned cars."),
    ("cat_share_housing_buildings", "cat_share_housing_buildings",
     "311 share: Housing, Heat & Code Enforcement", "percent", "", "reds", 1,
     "Share of 311 requests about heat, plumbing, blight, or building code."),
    ("cat_share_streetlights_signals", "cat_share_streetlights_signals",
     "311 share: Streetlights, Signals & Signs", "percent", "", "oranges", 1,
     "Share of 311 requests about street lights, traffic signals, or signs."),
    ("cat_share_noise", "cat_share_noise",
     "311 share: Noise Complaints", "percent", "", "pinks", 1,
     "Share of 311 requests about residential, commercial, or music noise."),
    ("cat_share_trees_parks", "cat_share_trees_parks",
     "311 share: Trees, Weeds & Parks", "percent", "", "greens", 1,
     "Share of 311 requests about street trees, overgrowth, weeds, or parks."),
    ("cat_share_water_sewer_drainage", "cat_share_water_sewer_drainage",
     "311 share: Water, Sewer & Drainage", "percent", "", "blues", 1,
     "Share of 311 requests about water leaks, catch basins, sewers, or floods."),
    ("cat_share_graffiti_vandalism", "cat_share_graffiti_vandalism",
     "311 share: Graffiti & Vandalism", "percent", "", "purples", 1,
     "Share of 311 requests about graffiti removal or vandalism."),
    ("cat_share_animals_pests", "cat_share_animals_pests",
     "311 share: Animals, Rodents & Pests", "percent", "", "yellow_brown", 1,
     "Share of 311 requests about stray/dead animals, rodents, or pests."),
    ("cat_share_homelessness_encampments", "cat_share_homelessness_encampments",
     "311 share: Homelessness & Encampments", "percent", "", "pinks", 1,
     "Share of 311 requests about unhoused outreach or encampments."),
    ("cat_share_snow_weather", "cat_share_snow_weather",
     "311 share: Snow, Ice & Weather", "percent", "", "blues", 1,
     "Share of 311 requests about snow plowing, icy streets, or storm damage."),
    ("cat_share_general_inquiry", "cat_share_general_inquiry",
     "311 share: General Inquiries", "percent", "", "teal", 1,
     "Share of 311 requests logged as general information or referral inquiries."),
)

# Synthetic cross-city reference year shown in the Map/Browse year selector.
REFERENCE_YEAR = datetime.now(timezone.utc).year - 1


def latest_complete_year(ref_year: int = None) -> int:
    """Latest completed calendar year (prefers complete annual snapshots over YTD)."""
    cy = ref_year or datetime.now(timezone.utc).year
    return cy - 1


# Which year a feed is shown with: the latest finished calendar year that has
# requests in at least ten months, else the latest finished year, else this one.
ARCHIVE_ORDER = (
    "CASE WHEN year <= ? THEN 0 ELSE 1 END, is_complete_year DESC, year DESC"
)


def preferred_years(conn) -> dict:
    """{source_id: year} of the archive each feed is shown with."""
    out = {}
    for sid, year in conn.execute(
        "SELECT source_id, year FROM archives_311 "
        f"WHERE extract_status = 'ok' ORDER BY {ARCHIVE_ORDER}",
        (latest_complete_year(),),
    ):
        out.setdefault(sid, year)
    return out


def db_path() -> Path:
    override = os.environ.get("US_311_DB_PATH")
    return Path(override) if override else db.DB_311_PATH


def _open_readonly():
    path = db_path()
    if not path.exists():
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def db_version() -> str:
    """Changes whenever us_311.db is updated; folded into map cache keys."""
    path = db_path()
    if not path.exists():
        return "none"
    st = path.stat()
    return f"{st.st_mtime_ns}:{st.st_size}"


def available_metric_keys() -> set:
    """Metric keys present for at least one 7-digit Census Place."""
    conn = _open_readonly()
    if conn is None:
        return set()
    try:
        rows = conn.execute(
            "SELECT DISTINCT metric_key FROM city_metrics_311 "
            "WHERE LENGTH(place_geoid) = 7 AND value_num IS NOT NULL"
        ).fetchall()
        return {r[0] for r in rows}
    except sqlite3.Error:
        return set()
    finally:
        conn.close()


def metric_values(metric_key: str) -> dict:
    """
    {place_geoid: value_num} across all US cities with data for `metric_key`.
    Uses each city's latest complete annual dataset (falling back to YTD).
    """
    conn = _open_readonly()
    if conn is None:
        return {}
    try:
        years = preferred_years(conn)
        out = {}
        for r in conn.execute(
            "SELECT place_geoid, source_id, year, value_num "
            "FROM city_metrics_311 "
            "WHERE metric_key = ? AND LENGTH(place_geoid) = 7 "
            "AND value_num IS NOT NULL ORDER BY place_geoid, year DESC",
            (metric_key,),
        ):
            if years.get(r["source_id"], r["year"]) == r["year"]:
                out.setdefault(r["place_geoid"], r["value_num"])
        return out
    except sqlite3.Error:
        return {}
    finally:
        conn.close()


def city_geoids() -> list:
    """Sorted list of 7-digit place_geoids having extracted 311 metrics."""
    conn = _open_readonly()
    if conn is None:
        return []
    try:
        rows = conn.execute(
            "SELECT DISTINCT place_geoid FROM city_metrics_311 "
            "WHERE LENGTH(place_geoid) = 7 ORDER BY place_geoid"
        ).fetchall()
        return [r[0] for r in rows]
    except sqlite3.Error:
        return []
    finally:
        conn.close()


# A year is lopsided when three months hold more than half of its requests. In
# the 2025 feeds the share is at most 43% for steady cities and at least 51% for
# feeds that started, stopped or dropped old rows during the year.
_MAX_TOP3_MONTH_SHARE = 50.0


def _is_benchmark_cohort(scope: str, smode: str, year, rows_proc,
                         total_year, vals: dict) -> int:
    """1 iff a city's archive is a complete, uncapped, steady 2025."""
    if scope != "comprehensive_active" or smode != "Full" or year != 2025:
        return 0
    if (rows_proc or 0) < 500 or (total_year and (rows_proc or 0) < total_year):
        return 0
    top3 = vals.get("top3_month_share")
    if (vals.get("months_covered") or 0) < 10 or top3 is None:
        return 0
    return int(top3 <= _MAX_TOP3_MONTH_SHARE)


# Suppress a city's duration percentiles when more than 10% of its closing dates
# are earlier than the creation date, and any metric with a reference n < 15.
_MAX_CLOSED_BEFORE_CREATED = 10.0
_DURATION_METRIC_KEYS = frozenset({
    "median_days_to_close", "p90_days_to_close",
    "pct_closed_30d", "pct_closed_90d",
})
_MIN_PERCENTILE_REF_N = 15


def benchmark_cohort(conn) -> dict:
    """{place_geoid: {metric_key: value}} for the screened comparison group."""
    vals = {}
    for sid, key, value in conn.execute(
        "SELECT source_id, metric_key, value_num FROM city_metrics_311 "
        "WHERE year = 2025 AND value_num IS NOT NULL"
    ):
        vals.setdefault(sid, {})[key] = value
    return {
        r["place_geoid"]: vals[r["source_id"]] for r in conn.execute(
            "SELECT s.source_id, s.place_geoid, s.dataset_scope, "
            "s.access_method, a.year, a.rows_archived, a.total_year_rows "
            "FROM sources_311 s JOIN archives_311 a "
            "  ON a.source_id = s.source_id AND a.extract_status = 'ok' "
            "WHERE a.year = 2025 AND LENGTH(s.place_geoid) = 7 "
            "ORDER BY s.place_geoid"
        ) if r["source_id"] in vals and _is_benchmark_cohort(
            r["dataset_scope"],
            _sampling_mode(r["access_method"], r["rows_archived"],
                           r["total_year_rows"]),
            r["year"], r["rows_archived"], r["total_year_rows"],
            vals[r["source_id"]],
        )
    }


def _national_percentiles(conn, city_vals: dict) -> dict:
    """Percentiles of one cohort city within the cohort (reference n >= 15)."""
    pcts = {}
    clock_defect = (
        (city_vals.get("pct_closed_before_created") or 0)
        > _MAX_CLOSED_BEFORE_CREATED
    )
    cohort = benchmark_cohort(conn).values()
    for key, val in city_vals.items():
        if clock_defect and key in _DURATION_METRIC_KEYS:
            continue
        vals = sorted(v[key] for v in cohort if key in v)
        n = len(vals)
        if n >= _MIN_PERCENTILE_REF_N:
            pcts[key] = round(min(bisect.bisect_left(vals, val), n - 1) / (n - 1) * 100, 1)
    return pcts


def _parse_json(raw):
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return None


def _sampling_mode(access_method: str, rows_processed: int, total_year_rows) -> str:
    am = (access_method or "").lower()
    if rows_processed and rows_processed >= (total_year_rows or rows_processed or 0):
        return "Full"
    if am in ("ckan", "csv", "csv_zip"):
        return "CSV-200k"
    return "Strat-12m" if am == "socrata" else "Prefix"


sampling_mode = _sampling_mode


def _load_place_portal(conn, place_geoid: str):
    """Fetch nationwide portal/county metadata for one Census Place, or None."""
    try:
        row = conn.execute(
            "SELECT * FROM place_portals_311 WHERE place_geoid = ?",
            (place_geoid,),
        ).fetchone()
        return dict(row) if row is not None else None
    except sqlite3.Error:
        return None


def _load_county_311(conn, county_311_sid: str):
    """Fetch countywide 311 metadata when a place falls inside a 311 county."""
    if not county_311_sid:
        return None
    try:
        row = conn.execute(
            "SELECT source_id, jurisdiction, state, voice_311, voice_311_url, "
            "portal_name, portal_url, dataset_name, dataset_url, dataset_scope "
            "FROM sources_311 WHERE source_id = ?",
            (county_311_sid,),
        ).fetchone()
        return dict(row) if row is not None else None
    except sqlite3.Error:
        return None


def _load_city_311(place_geoid: str, full: bool = False):
    """
    Load 311 data for one Census Place (`place_geoid`), or None.
    When `full=False` (public city page), returns the readable 311 summary for
    row-level cities OR nationwide portal/county availability from
    `place_portals_311` for any of the 32,330 US Census Places.
    When `full=True` (research download), returns only curated `sources_311`
    bundles (with every raw attribute, profile, drift & category).
    """
    conn = _open_readonly()
    if conn is None:
        return None
    try:
        src = conn.execute(
            "SELECT * FROM sources_311 WHERE place_geoid = ? "
            "ORDER BY COALESCE(total_rows, 0) DESC LIMIT 1",
            (place_geoid,),
        ).fetchone()
        pp = _load_place_portal(conn, place_geoid)
        if src is None:
            if full or pp is None:
                return None
            c311 = _load_county_311(conn, pp.get("county_311_source_id"))
            return {
                "source": {
                    "source_id": f"portal_{place_geoid}",
                    "jurisdiction": pp["name"],
                    "state": pp["state"],
                    "platform": pp.get("portal_vendor") or "Municipal Website",
                    "access_method": "portal_only",
                    "dataset_scope": pp["portal_tier"],
                    "dataset_name": None,
                    "dataset_url": None,
                    "voice_311": pp.get("voice_311") or "unverified",
                    "voice_311_scope": None,
                    "voice_311_url": pp.get("voice_311_url"),
                    "portal_name": pp.get("portal_name"),
                    "portal_url": pp.get("portal_url"),
                    "portal_vendor": pp.get("portal_vendor"),
                    "municipal_url": pp.get("municipal_url"),
                    "open_data_url": pp.get("open_data_url"),
                    "is_incorporated": bool(pp.get("is_incorporated")),
                    "county_name": pp.get("county_name"),
                    "county_portal_url": pp.get("county_portal_url"),
                    "county_portal_name": pp.get("county_portal_name"),
                    "county_311": c311,
                    "total_rows": None,
                    "parse_notes": None,
                    "extraction_status": "not_applicable",
                },
                "archive": None,
                "common_metrics": [],
                "top_categories": [],
            }
        sid = src["source_id"]

        lcy = latest_complete_year()
        arch_rows = conn.execute(
            "SELECT * FROM archives_311 WHERE source_id = ? "
            "AND extract_status = 'ok' "
            f"ORDER BY {ARCHIVE_ORDER}",
            (sid, lcy),
        ).fetchall()
        arch = arch_rows[0] if arch_rows else None
        available_years = sorted(
            {r["year"] for r in arch_rows if r["year"]}, reverse=True
        )
        year = arch["year"] if arch else None
        active_table = arch["table_key"] if arch else None
        pq_path = (
            Path(arch["parquet_path"])
            if arch and arch["parquet_path"] else None
        )
        field_names = [
            r[0] for r in conn.execute(
                "SELECT raw_name FROM schema_fields_311 WHERE source_id = ?",
                (sid,),
            ).fetchall()
        ]
        restricted = is_redistribution_restricted(dict(src), field_names)
        can_download_bundle = bool(
            arch
            and not restricted
            and src["dataset_scope"] not in (
                "portal_no_open_data", "dashboard_or_aggregate_only",
            )
        )
        can_download_raw = bool(
            pq_path
            and pq_path.exists()
            and not restricted
            and src["dataset_scope"] not in (
                "portal_no_open_data", "dashboard_or_aggregate_only",
            )
        )
        has_raw_archive = can_download_raw

        metric_rows = []
        if year is not None:
            metric_rows = [
                dict(r) for r in conn.execute(
                    "SELECT metric_key, metric_scope, metric_label, value_num, "
                    "value_text, unit, sample_n, source_url "
                    "FROM city_metrics_311 WHERE source_id = ? AND year = ? "
                    "ORDER BY metric_key",
                    (sid, year),
                ).fetchall()
            ]
        val_map = {
            r["metric_key"]: r["value_num"]
            for r in metric_rows if r["value_num"] is not None
        }
        smode_cur = (
            _sampling_mode(
                src["access_method"], arch["rows_archived"],
                arch["total_year_rows"],
            )
            if arch else None
        )
        pct_eligible = bool(
            arch
            and _is_benchmark_cohort(
                src["dataset_scope"], smode_cur, year,
                arch["rows_archived"], arch["total_year_rows"], val_map,
            )
        )
        pcts = _national_percentiles(conn, val_map) if pct_eligible else {}
        restricted = is_redistribution_restricted(dict(src), field_names)
        map_lookup = {m[1]: f"three11_{m[0]}" for m in MAP_311_METRICS}
        for r in metric_rows:
            r["pct"] = pcts.get(r["metric_key"])
            r["map_metric_id"] = map_lookup.get(r["metric_key"])
            if restricted:
                r["source_url"] = None

        categories = []
        if year is not None:
            cat_rows = conn.execute(
                "SELECT raw_category, canonical_category, request_count "
                "FROM category_counts_311 WHERE source_id = ? AND year = ? "
                "ORDER BY request_count DESC",
                (sid, year),
            ).fetchall()
            tot_cat = conn.execute(
                "SELECT COALESCE(SUM(request_count), 0) "
                "FROM category_counts_311 WHERE source_id = ? AND year = ?",
                (sid, year),
            ).fetchone()[0]
            for r in cat_rows:
                if not full and not _is_safe_public_category(
                    r["raw_category"], r["request_count"]
                ):
                    continue
                cc = r["canonical_category"]
                categories.append({
                    "raw_category": r["raw_category"],
                    "canonical_category": cc,
                    "canonical_label": metrics.CANONICAL_CATEGORY_LABELS.get(
                        cc, "Other / Unclassified"
                    ),
                    "request_count": r["request_count"],
                    "share_pct": (
                        round(r["request_count"] / tot_cat * 100, 2)
                        if tot_cat else 0.0
                    ),
                })
                if not full and len(categories) >= 12:
                    break

        c311 = (
            _load_county_311(conn, pp.get("county_311_source_id"))
            if pp else None
        )
        raw_portal = src["portal_url"] or (pp.get("portal_url") if pp else None)
        safe_portal = (
            (pp.get("municipal_url") if pp else None)
            if (restricted and is_unsafe_pii_url(raw_portal)) else raw_portal
        )
        result = {
            "source": {
                "source_id": sid,
                "jurisdiction": src["jurisdiction"],
                "state": src["state"],
                "platform": src["platform"],
                "access_method": src["access_method"],
                "dataset_scope": src["dataset_scope"],
                "dataset_name": "Municipal 311 service requests" if restricted else src["dataset_name"],
                "dataset_url": None if restricted else src["dataset_url"],
                "voice_311": src["voice_311"] or (pp.get("voice_311") if pp else None),
                "voice_311_scope": src["voice_311_scope"],
                "voice_311_url": src["voice_311_url"] or (pp.get("voice_311_url") if pp else None),
                "portal_name": src["portal_name"] or (pp.get("portal_name") if pp else None),
                "portal_url": safe_portal,
                "portal_vendor": pp.get("portal_vendor") if pp else None,
                "municipal_url": pp.get("municipal_url") if pp else None,
                "open_data_url": None if restricted else (pp.get("open_data_url") if pp else None),
                "is_incorporated": bool(pp.get("is_incorporated")) if pp else True,
                "county_name": pp.get("county_name") if pp else None,
                "county_portal_url": pp.get("county_portal_url") if pp else None,
                "county_portal_name": pp.get("county_portal_name") if pp else None,
                "county_311": c311,
                "total_rows": src["total_rows"],
                "parse_notes": None if restricted else src["parse_notes"],
                "extraction_status": (
                    "extracted" if arch else (
                        "not_applicable"
                        if src["dataset_scope"] in ("portal_no_open_data", "dashboard_or_aggregate_only")
                        else "unavailable"
                    )
                ),
            },
            "archive": {
                "year": year, "table_key": active_table,
                "sampling_mode": _sampling_mode(
                    src["access_method"], arch["rows_archived"], arch["total_year_rows"],
                ),
                "rows_analyzed": arch["rows_archived"] if arch else 0,
                "total_year_rows": arch["total_year_rows"] if arch else None,
                "is_complete_year": bool(arch["is_complete_year"] if arch else 0),
                "has_raw_archive": has_raw_archive, "can_download_bundle": can_download_bundle,
                "can_download_raw": can_download_raw, "available_years": available_years,
                "percentile_cohort": "comprehensive_active_full_steady_2025" if pct_eligible else None,
            } if arch else None,
            "common_metrics": metric_rows,
            "top_categories": categories,
        }
        if not full:
            return result

        tables = [
            dict(r) for r in conn.execute(
                "SELECT table_key, year_label, table_name, table_url, format, "
                "row_count, field_count, http_status "
                "FROM source_tables_311 WHERE source_id = ? "
                "ORDER BY year_label DESC, table_key",
                (sid,),
            ).fetchall()
        ]
        if active_table is None and tables:
            active_table = tables[0]["table_key"]

        prof_by_name = {}
        if year is not None and active_table:
            for r in conn.execute(
                "SELECT * FROM field_profiles_311 "
                "WHERE source_id = ? AND table_key = ? AND year = ?",
                (sid, active_table, year),
            ).fetchall():
                prof_by_name[r["raw_name"]] = dict(r)

        active_fields = []
        active_lower = set()
        if active_table:
            for r in conn.execute(
                "SELECT raw_name, raw_type, description, canonical_field, "
                "non_null_rate, distinct_count, sample_values_json "
                "FROM schema_fields_311 WHERE source_id = ? AND table_key = ? "
                "ORDER BY field_index",
                (sid, active_table),
            ).fetchall():
                raw = r["raw_name"]
                active_lower.add(raw.lower())
                prof = prof_by_name.get(raw)
                pii_col = metrics.is_pii_column(raw)
                active_fields.append({
                    "raw_name": raw,
                    "raw_type": r["raw_type"],
                    "description": r["description"],
                    "canonical_field": r["canonical_field"],
                    "is_unique": r["canonical_field"] is None,
                    "non_null_rate": (
                        prof["non_null_rate"] if prof
                        else r["non_null_rate"]
                    ),
                    "distinct_count": (
                        prof["distinct_count"] if prof
                        else r["distinct_count"]
                    ),
                    "distinct_capped": bool(
                        prof["distinct_capped"] if prof else 0
                    ),
                    "top_values": (
                        None if pii_col or not prof
                        else _parse_json(prof["top_values_json"])
                    ),
                    "numeric_stats": (
                        None if pii_col or not prof
                        else _parse_json(prof["numeric_stats_json"])
                    ),
                    "sample_values": (
                        None if pii_col
                        else _parse_json(r["sample_values_json"])
                    ),
                })

        hist_only = []
        seen_hist = set()
        for r in conn.execute(
            "SELECT raw_name, canonical_field, "
            "GROUP_CONCAT(DISTINCT year_label) AS years "
            "FROM schema_fields_311 WHERE source_id = ? "
            "GROUP BY LOWER(raw_name) ORDER BY raw_name",
            (sid,),
        ).fetchall():
            low = r["raw_name"].lower()
            if low not in active_lower and low not in seen_hist:
                seen_hist.add(low)
                hist_only.append({
                    "raw_name": r["raw_name"],
                    "canonical_field": r["canonical_field"],
                    "years": r["years"],
                })

        result["tables"] = tables
        result["attributes"] = active_fields
        result["historical_only_attributes"] = hist_only
        result["archives_history"] = [
            {
                "year": r["year"],
                "table_key": r["table_key"],
                "sampling_mode": _sampling_mode(
                    src["access_method"], r["rows_archived"],
                    r["total_year_rows"],
                ),
                "rows_archived": r["rows_archived"],
                "total_year_rows": r["total_year_rows"],
                "file_bytes": r["file_bytes"],
                "archived_at": r["archived_at"],
            }
            for r in arch_rows
        ]
        result["metrics_history"] = [
            dict(r) for r in conn.execute(
                "SELECT year, metric_key, metric_scope, metric_label, "
                "value_num, value_text, unit, sample_n, source_url "
                "FROM city_metrics_311 WHERE source_id = ? "
                "ORDER BY year DESC, metric_key",
                (sid,),
            ).fetchall()
        ]
        return result
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def city_profile(place_geoid: str):
    """Readable public 311 summary for `/api/profile/city/{place_geoid}`."""
    return _load_city_311(place_geoid, full=False)


def city_research_bundle(place_geoid: str):
    """Full internal 311 schema, profiles, drift & categories for export."""
    return _load_city_311(place_geoid, full=True)


def city_archive_fields(place_geoid: str, year: int = None) -> list:
    """Return `schema_fields_311` for the exact table_key backing a city's archive."""
    conn = _open_readonly()
    if conn is None:
        return []
    try:
        if year is not None:
            row = conn.execute(
                "SELECT a.source_id, a.table_key FROM archives_311 a "
                "JOIN sources_311 s ON s.source_id = a.source_id "
                "WHERE s.place_geoid = ? AND a.year = ? "
                "AND a.extract_status = 'ok' ORDER BY a.archived_at DESC LIMIT 1",
                (place_geoid, year),
            ).fetchone()
        else:
            lcy = latest_complete_year()
            row = conn.execute(
                "SELECT a.source_id, a.table_key FROM archives_311 a "
                "JOIN sources_311 s ON s.source_id = a.source_id "
                "WHERE s.place_geoid = ? AND a.extract_status = 'ok' "
                f"ORDER BY {ARCHIVE_ORDER} LIMIT 1",
                (place_geoid, lcy),
            ).fetchone()
        if row is None:
            return []
        return [
            dict(r) for r in conn.execute(
                "SELECT raw_name, raw_type, canonical_field, field_index "
                "FROM schema_fields_311 "
                "WHERE source_id = ? AND table_key = ? ORDER BY field_index",
                (row["source_id"], row["table_key"]),
            ).fetchall()
        ]
    except sqlite3.Error:
        return []
    finally:
        conn.close()


def city_parquet_archive(place_geoid: str, year: int = None):
    """(Path, jurisdiction, year) of a city's raw Parquet archive, or None."""
    conn = _open_readonly()
    if conn is None:
        return None
    try:
        if year is not None:
            row = conn.execute(
                "SELECT a.parquet_path, a.year, s.jurisdiction "
                "FROM archives_311 a "
                "JOIN sources_311 s ON s.source_id = a.source_id "
                "WHERE s.place_geoid = ? AND a.year = ? "
                "AND a.extract_status = 'ok' AND a.parquet_path IS NOT NULL "
                "ORDER BY a.archived_at DESC LIMIT 1",
                (place_geoid, year),
            ).fetchone()
        else:
            lcy = latest_complete_year()
            row = conn.execute(
                "SELECT a.parquet_path, a.year, s.jurisdiction "
                "FROM archives_311 a "
                "JOIN sources_311 s ON s.source_id = a.source_id "
                "WHERE s.place_geoid = ? AND a.extract_status = 'ok' "
                "AND a.parquet_path IS NOT NULL "
                f"ORDER BY {ARCHIVE_ORDER} LIMIT 1",
                (place_geoid, lcy),
            ).fetchone()
        if row is None:
            return None
        path = Path(row["parquet_path"])
        if not path.exists():
            return None
        return path, row["jurisdiction"], row["year"]
    except sqlite3.Error:
        return None
    finally:
        conn.close()


_SCOPE_TO_STATUS = {
    "comprehensive_active": "row_level_comprehensive",
    "comprehensive_archived": "row_level_archived",
    "partial_subset": "row_level_partial",
    "dashboard_or_aggregate_only": "dashboard_or_aggregate_only",
    "portal_no_open_data": "portal_no_open_data",
}


def city_export_columns() -> tuple:
    """
    (headers, {place_geoid: [values]}) for appending normalized 311 data,
    availability status, and extraction provenance to `/api/export/cities`.
    """
    conn = _open_readonly()
    if conn is None:
        return [], {}
    try:
        keys = [m[1] for m in MAP_311_METRICS]
        headers = [
            "three11_data_status", "three11_voice_311", "three11_portal_url",
            "three11_year", "three11_platform", "three11_sampling_mode",
            "three11_months_covered", "three11_benchmark_cohort",
            "three11_rows_processed", "three11_rows_total_year",
            "three11_status_recognized_n", "three11_pct_closed_30d",
            "three11_pct_closed_90d", "three11_net_non_inquiry_per_1k",
            "three11_top_category", "three11_top_channel",
        ] + [f"three11_{k}" for k in keys]

        src_by_geoid = {}
        for r in conn.execute(
            "SELECT source_id, place_geoid, platform, access_method, "
            "dataset_scope, voice_311, portal_url, dataset_url, parse_notes "
            "FROM sources_311 WHERE LENGTH(place_geoid) = 7"
        ).fetchall():
            gid = r["place_geoid"]
            prev = src_by_geoid.get(gid)
            if prev is None or (
                prev["dataset_scope"] in ("portal_no_open_data", "dashboard_or_aggregate_only")
                and r["dataset_scope"] not in ("portal_no_open_data", "dashboard_or_aggregate_only")
            ):
                src_by_geoid[gid] = dict(r)
        fields_by_sid = {}
        pii_sids = set()
        for sid_r, raw_n in conn.execute(
            "SELECT DISTINCT source_id, raw_name FROM schema_fields_311"
        ).fetchall():
            fields_by_sid.setdefault(sid_r, []).append(raw_n)
            if (
                re.sub(r"[^a-z0-9]+", "_", (raw_n or "").lower()).strip("_")
                in PII_FIELD_TOKENS
            ):
                pii_sids.add(sid_r)

        lcy = latest_complete_year()
        arch_by_sid = {}
        for r in conn.execute(
            "SELECT source_id, year, rows_archived, total_year_rows "
            "FROM archives_311 WHERE extract_status = 'ok' "
            f"ORDER BY {ARCHIVE_ORDER}",
            (lcy,),
        ).fetchall():
            arch_by_sid.setdefault(r["source_id"], dict(r))

        years = preferred_years(conn)
        by_city = {}
        for r in conn.execute(
            "SELECT place_geoid, source_id, year, metric_key, value_num, "
            "value_text, sample_n "
            "FROM city_metrics_311 WHERE LENGTH(place_geoid) = 7 "
            "ORDER BY place_geoid, year DESC"
        ):
            if years.get(r["source_id"], r["year"]) != r["year"]:
                continue
            entry = by_city.setdefault(
                r["place_geoid"], {"year": r["year"], "vals": {}})
            if r["year"] == entry["year"]:
                entry["vals"][r["metric_key"]] = (r["value_num"], r["value_text"], r["sample_n"])

        portal_by_geoid = {}
        try:
            for r in conn.execute(
                "SELECT place_geoid, portal_tier, voice_311, portal_url, "
                "municipal_url, county_portal_url, portal_vendor "
                "FROM place_portals_311 WHERE LENGTH(place_geoid) = 7"
            ).fetchall():
                portal_by_geoid[r["place_geoid"]] = dict(r)
        except sqlite3.Error:
            portal_by_geoid = {}

        out = {}
        all_gids = set(src_by_geoid) | set(by_city) | set(portal_by_geoid)
        for gid in all_gids:
            src = src_by_geoid.get(gid) or {}
            pp = portal_by_geoid.get(gid) or {}
            scope = src.get("dataset_scope") or ""
            status = _SCOPE_TO_STATUS.get(scope, scope) if scope else pp.get("portal_tier")
            sid_cur = src.get("source_id")
            restricted = bool(
                src and (
                    sid_cur in pii_sids
                    or is_redistribution_restricted(src, fields_by_sid.get(sid_cur))
                )
            )
            cand_portal = src.get("portal_url") or pp.get("portal_url")
            if restricted:
                portal = (
                    pp.get("municipal_url")
                    if is_unsafe_pii_url(cand_portal) else (cand_portal or pp.get("municipal_url"))
                )
            else:
                portal = (
                    cand_portal or src.get("dataset_url")
                    or pp.get("municipal_url") or pp.get("county_portal_url") or None
                )
            voice = src.get("voice_311") or pp.get("voice_311")
            platform = src.get("platform") or pp.get("portal_vendor")
            arch = arch_by_sid.get(sid_cur)
            entry = None if restricted else by_city.get(gid)
            if entry:
                vals = entry["vals"]
                smode = (
                    _sampling_mode(src.get("access_method"), arch["rows_archived"], arch["total_year_rows"])
                    if arch else None
                )
                top_cat = vals.get("top_category", (None, None, None))[1]
                if top_cat and not _is_safe_public_category(top_cat, 2):
                    top_cat = None
                st_recog = vals["pct_closed"][2] if "pct_closed" in vals else None
                p30 = vals.get("pct_closed_30d", (None, None, None))[0]
                p90 = vals.get("pct_closed_90d", (None, None, None))[0]
                r1k = vals.get("requests_per_1k", (None, None, None))[0]
                has_cat = "distinct_categories" in vals
                gen_sh = vals.get("cat_share_general_inquiry", (0.0, None, None))[0] or 0.0
                net_r1k = round(r1k * (1.0 - gen_sh / 100.0), 3) if (r1k is not None and has_cat) else None
                mcov_raw = vals.get("months_covered", (None, None, None))[0]
                mcov = int(mcov_raw) if mcov_raw is not None else None
                rows_proc = arch["rows_archived"] if arch else None
                tot_yr = (arch["total_year_rows"] or arch["rows_archived"]) if arch else None
                in_cohort = _is_benchmark_cohort(
                    scope, smode, entry["year"], rows_proc, tot_yr,
                    {k: v[0] for k, v in vals.items()})
                out[gid] = [
                    status, voice, portal, entry["year"], platform, smode,
                    mcov, in_cohort, rows_proc, tot_yr, st_recog, p30, p90,
                    net_r1k, top_cat, vals.get("top_channel", (None, None, None))[1],
                ] + [vals.get(k, (None, None, None))[0] for k in keys]
            else:
                if status and status.startswith("row_level_"):
                    suffix = "_restricted" if restricted else "_unextracted"
                    status = f"{status}{suffix}"
                out[gid] = [
                    status, voice, portal, None, platform, None, None, 0,
                    None, None, None, None, None, None, None, None,
                ] + [None] * len(keys)
        return headers, out
    except sqlite3.Error:
        return [], {}
    finally:
        conn.close()
