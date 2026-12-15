"""
Read-only county 311 profile queries over `us_311.db` for
`/api/profile/county/{county_fips}`.

Supports all 3,222 US counties:
  - 10 counties with countywide row-level 311 archives in `sources_311`
    (applying the same restriction/metadata scrubbing used on city profiles),
  - 3,212 additional counties backed by `county_portals_311` (336 verified
    county reporting portals, 114 open-data portals, 3,080 county websites),
  - plus links to any incorporated cities/places within the county that
    publish their own municipal row-level 311 dataset.
"""

from pathlib import Path
import re
import sqlite3

from fastapi import HTTPException

from . import metrics, queries

_ADDRESS_LIKE_RE = re.compile(
    r"(\b\d{6,}\b|\b\d{2,}\s+[a-z0-9.\-]+\s+"
    r"(st|street|ave|avenue|rd|road|blvd|boulevard|dr|drive|ln|lane|"
    r"ct|court|way|pl|place|pkwy|parkway|cir|circle|ter|terrace)\b)",
    re.I,
)


def _open_readonly():
    path = queries.db_path()
    if not path.exists():
        return None
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _is_safe_category(label: str, count: int) -> bool:
    if not label or count < 2:
        return False
    return not _ADDRESS_LIKE_RE.search(label)


def _is_unsafe_url(url: str) -> bool:
    low = (url or "").lower()
    return any(tok in low for tok in ("arcgis.com", "featureserver", "mapserver"))


def _sampling_mode(access_method: str, rows_archived: int, total_rows) -> str:
    if access_method == "open311":
        return "Open311 90-day window"
    if total_rows and rows_archived and rows_archived < int(total_rows) * 0.99:
        return f"Sampled ({rows_archived:,} of {int(total_rows):,})"
    return "Full"


def _load_county_portal(conn, county_fips: str):
    try:
        row = conn.execute(
            "SELECT * FROM county_portals_311 WHERE county_fips = ?",
            (county_fips,),
        ).fetchone()
        return dict(row) if row is not None else None
    except sqlite3.Error:
        return None


def _load_municipal_places(conn, county_fips: str) -> list:
    """Cities/places inside this county with a cataloged row-level 311 feed."""
    try:
        rows = conn.execute(
            "SELECT p.place_geoid, p.name, p.state, s.dataset_scope, "
            "COALESCE(MAX(a.rows_archived), s.total_rows, 0) AS sort_rows "
            "FROM place_portals_311 p "
            "JOIN sources_311 s ON s.place_geoid = p.place_geoid "
            "LEFT JOIN archives_311 a "
            "  ON a.source_id = s.source_id AND a.extract_status = 'ok' "
            "WHERE p.county_fips = ? "
            "  AND s.dataset_scope NOT IN "
            "  ('portal_no_open_data', 'dashboard_or_aggregate_only') "
            "GROUP BY p.place_geoid "
            "ORDER BY sort_rows DESC, COALESCE(p.population, 0) DESC "
            "LIMIT 20",
            (county_fips,),
        ).fetchall()
        return [
            {
                "place_geoid": r["place_geoid"],
                "name": r["name"],
                "state": r["state"],
                "dataset_scope": r["dataset_scope"],
            }
            for r in rows
        ]
    except sqlite3.Error:
        return []


def _load_metrics(conn, sid: str, year: int, restricted: bool) -> list:
    if year is None:
        return []
    rows = [
        dict(r) for r in conn.execute(
            "SELECT metric_key, metric_scope, metric_label, value_num, "
            "value_text, unit, sample_n, source_url "
            "FROM city_metrics_311 WHERE source_id = ? AND year = ? "
            "ORDER BY metric_key",
            (sid, year),
        ).fetchall()
    ]
    for r in rows:
        r["pct"] = None
        r["map_metric_id"] = None
        if restricted:
            r["source_url"] = None
    return rows


def _load_categories(conn, sid: str, year: int) -> list:
    if year is None:
        return []
    tot_cat = conn.execute(
        "SELECT COALESCE(SUM(request_count), 0) "
        "FROM category_counts_311 WHERE source_id = ? AND year = ?",
        (sid, year),
    ).fetchone()[0]
    cat_rows = conn.execute(
        "SELECT raw_category, canonical_category, request_count "
        "FROM category_counts_311 WHERE source_id = ? AND year = ? "
        "ORDER BY request_count DESC",
        (sid, year),
    ).fetchall()
    out = []
    for r in cat_rows:
        if not _is_safe_category(r["raw_category"], r["request_count"]):
            continue
        cc = r["canonical_category"]
        out.append({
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
        if len(out) >= 12:
            break
    return out


def _portal_only_payload(county_fips: str, cp: dict, municipal_places: list):
    if cp is None and not municipal_places:
        return None
    cp = cp or {}
    if cp.get("portal_url"):
        scope = "dedicated_311_portal"
    elif cp.get("website_url"):
        scope = "county_website_only"
    else:
        scope = "no_portal_found"
    return {
        "source": {
            "source_id": f"county_portal_{county_fips}",
            "jurisdiction": cp.get("county_name"),
            "state": cp.get("state"),
            "platform": cp.get("portal_vendor") or "County Website",
            "access_method": "portal_only",
            "dataset_scope": scope,
            "dataset_name": None,
            "dataset_url": None,
            "voice_311": cp.get("voice_311") or "unverified",
            "voice_311_scope": None,
            "voice_311_url": None,
            "portal_name": cp.get("portal_name"),
            "portal_url": cp.get("portal_url"),
            "portal_vendor": cp.get("portal_vendor"),
            "municipal_url": cp.get("website_url"),
            "open_data_url": cp.get("open_data_url"),
            "municipal_places": municipal_places,
            "total_rows": None,
            "parse_notes": None,
            "extraction_status": "not_applicable",
        },
        "archive": None,
        "common_metrics": [],
        "top_categories": [],
    }


def county_profile(county_fips: str):
    """Readable public 311 summary for `/api/profile/county/{county_fips}`."""
    conn = _open_readonly()
    if conn is None:
        return None
    try:
        cp = _load_county_portal(conn, county_fips)
        municipal_places = _load_municipal_places(conn, county_fips)
        src = conn.execute(
            "SELECT * FROM sources_311 "
            "WHERE county_fips = ? AND place_geoid IS NULL "
            "ORDER BY COALESCE(total_rows, 0) DESC LIMIT 1",
            (county_fips,),
        ).fetchone()
        if src is None:
            return _portal_only_payload(county_fips, cp, municipal_places)

        sid = src["source_id"]
        lcy = queries.latest_complete_year()
        arch_rows = conn.execute(
            "SELECT * FROM archives_311 WHERE source_id = ? "
            "AND extract_status = 'ok' "
            "ORDER BY CASE WHEN year <= ? THEN 0 ELSE 1 END, year DESC",
            (sid, lcy),
        ).fetchall()
        arch = arch_rows[0] if arch_rows else None
        year = arch["year"] if arch else None
        field_names = [
            r[0] for r in conn.execute(
                "SELECT raw_name FROM schema_fields_311 WHERE source_id = ?",
                (sid,),
            ).fetchall()
        ]
        restricted = queries.is_redistribution_restricted(
            dict(src), field_names
        )
        raw_portal = src["portal_url"] or (cp.get("portal_url") if cp else None)
        safe_portal = (
            (cp.get("website_url") if cp else None)
            if (restricted and _is_unsafe_url(raw_portal)) else raw_portal
        )
        available_years = sorted(
            {r["year"] for r in arch_rows if r["year"]}, reverse=True
        )
        return {
            "source": {
                "source_id": sid,
                "jurisdiction": src["jurisdiction"],
                "state": src["state"],
                "platform": src["platform"],
                "access_method": src["access_method"],
                "dataset_scope": src["dataset_scope"],
                "dataset_name": (
                    "County 311 service requests"
                    if restricted else src["dataset_name"]
                ),
                "dataset_url": None if restricted else src["dataset_url"],
                "voice_311": (
                    src["voice_311"] or (cp.get("voice_311") if cp else None)
                ),
                "voice_311_scope": src["voice_311_scope"],
                "voice_311_url": src["voice_311_url"],
                "portal_name": (
                    src["portal_name"]
                    or (cp.get("portal_name") if cp else None)
                ),
                "portal_url": safe_portal,
                "portal_vendor": cp.get("portal_vendor") if cp else None,
                "municipal_url": cp.get("website_url") if cp else None,
                "open_data_url": (
                    None if restricted
                    else (cp.get("open_data_url") if cp else None)
                ),
                "municipal_places": municipal_places,
                "total_rows": src["total_rows"],
                "parse_notes": None if restricted else src["parse_notes"],
                "extraction_status": (
                    "extracted" if arch else "unavailable"
                ),
            },
            "archive": {
                "year": year,
                "table_key": arch["table_key"],
                "sampling_mode": _sampling_mode(
                    src["access_method"],
                    arch["rows_archived"],
                    arch["total_year_rows"],
                ),
                "rows_analyzed": arch["rows_archived"],
                "total_year_rows": arch["total_year_rows"],
                "is_complete_year": bool(arch["is_complete_year"]),
                "available_years": available_years,
                "percentile_cohort": None,
            } if arch else None,
            "common_metrics": _load_metrics(conn, sid, year, restricted),
            "top_categories": _load_categories(conn, sid, year),
        }
    except sqlite3.Error:
        return None
    finally:
        conn.close()


def state_311_summary(state_abbr: str):
    """Cities & counties with 311 datasets + portal counts for one state."""
    if not state_abbr:
        return None
    conn = _open_readonly()
    if conn is None:
        return None
    try:
        lcy = queries.latest_complete_year()
        city_rows = conn.execute(
            "SELECT s.place_geoid, s.jurisdiction, s.dataset_scope, "
            "a.year, a.rows_archived "
            "FROM sources_311 s "
            "JOIN archives_311 a "
            "  ON a.source_id = s.source_id AND a.extract_status = 'ok' "
            "WHERE s.state = ? AND LENGTH(s.place_geoid) = 7 "
            "ORDER BY s.place_geoid, "
            "CASE WHEN a.year <= ? THEN 0 ELSE 1 END, a.year DESC",
            (state_abbr, lcy),
        ).fetchall()
        cities_by_id = {}
        for r in city_rows:
            cities_by_id.setdefault(r["place_geoid"], {
                "place_geoid": r["place_geoid"],
                "name": r["jurisdiction"],
                "year": r["year"],
                "rows_archived": r["rows_archived"],
                "dataset_scope": r["dataset_scope"],
            })
        cities = sorted(
            cities_by_id.values(),
            key=lambda x: -(x["rows_archived"] or 0),
        )

        county_rows = conn.execute(
            "SELECT s.county_fips, s.jurisdiction, s.dataset_scope, "
            "a.year, a.rows_archived "
            "FROM sources_311 s "
            "JOIN archives_311 a "
            "  ON a.source_id = s.source_id AND a.extract_status = 'ok' "
            "WHERE s.state = ? AND s.place_geoid IS NULL "
            "  AND LENGTH(COALESCE(s.county_fips, '')) = 5 "
            "ORDER BY s.county_fips, "
            "CASE WHEN a.year <= ? THEN 0 ELSE 1 END, a.year DESC",
            (state_abbr, lcy),
        ).fetchall()
        counties_by_id = {}
        for r in county_rows:
            counties_by_id.setdefault(r["county_fips"], {
                "county_fips": r["county_fips"],
                "name": r["jurisdiction"],
                "year": r["year"],
                "rows_archived": r["rows_archived"],
                "dataset_scope": r["dataset_scope"],
            })
        counties = sorted(
            counties_by_id.values(),
            key=lambda x: -(x["rows_archived"] or 0),
        )

        place_portals = conn.execute(
            "SELECT COUNT(*) FROM place_portals_311 "
            "WHERE state = ? AND portal_tier = 'dedicated_311_portal'",
            (state_abbr,),
        ).fetchone()[0]
        county_portals = conn.execute(
            "SELECT COUNT(*) FROM county_portals_311 "
            "WHERE state = ? AND portal_url IS NOT NULL AND portal_url != ''",
            (state_abbr,),
        ).fetchone()[0]
        return {
            "state": state_abbr,
            "cities": cities,
            "counties": counties,
            "place_portal_count": int(place_portals or 0),
            "county_portal_count": int(county_portals or 0),
        }
    except sqlite3.Error:
        return None
    finally:
        conn.close()


_COUNTY_EXPORT_METRIC_KEYS = (
    "total_requests", "pct_closed", "median_days_to_close",
    "p90_days_to_close", "pct_sla_ontime", "pct_digital_channel",
    "pct_geocoded", "distinct_categories",
)


def county_export_columns() -> tuple:
    """(headers, {county_fips: row_vals}) for `/api/export/counties?include_311=true`."""
    headers = [
        "three11_data_status", "three11_year", "three11_sampling_mode",
        "three11_rows_archived", "three11_platform", "three11_portal_url",
        "three11_website_url",
    ] + [f"three11_{k}" for k in _COUNTY_EXPORT_METRIC_KEYS]
    conn = _open_readonly()
    if conn is None:
        return headers, {}
    try:
        lcy = queries.latest_complete_year()
        by_fips = {}
        for r in conn.execute("SELECT * FROM county_portals_311").fetchall():
            fips = r["county_fips"]
            status = (
                "dedicated_311_portal" if r["portal_url"]
                else ("county_website_only" if r["website_url"] else "no_portal_found")
            )
            by_fips[fips] = [
                status, None, None, None, r["portal_vendor"],
                r["portal_url"], r["website_url"],
            ] + [None] * len(_COUNTY_EXPORT_METRIC_KEYS)

        srcs = conn.execute(
            "SELECT * FROM sources_311 "
            "WHERE place_geoid IS NULL AND LENGTH(COALESCE(county_fips, '')) = 5"
        ).fetchall()
        for src in srcs:
            fips = src["county_fips"]
            sid = src["source_id"]
            arch = conn.execute(
                "SELECT * FROM archives_311 WHERE source_id = ? "
                "AND extract_status = 'ok' "
                "ORDER BY CASE WHEN year <= ? THEN 0 ELSE 1 END, year DESC "
                "LIMIT 1",
                (sid, lcy),
            ).fetchone()
            fields = [
                r[0] for r in conn.execute(
                    "SELECT raw_name FROM schema_fields_311 WHERE source_id = ?",
                    (sid,),
                ).fetchall()
            ]
            restricted = queries.is_redistribution_restricted(dict(src), fields)
            base = by_fips.get(fips) or [None] * len(headers)
            raw_portal = src["portal_url"] or base[5]
            safe_portal = (
                base[6] if (restricted and _is_unsafe_url(raw_portal))
                else raw_portal
            )
            year = arch["year"] if arch else None
            mvals = {}
            if year is not None:
                for mr in conn.execute(
                    "SELECT metric_key, value_num FROM city_metrics_311 "
                    "WHERE source_id = ? AND year = ?",
                    (sid, year),
                ).fetchall():
                    mvals[mr["metric_key"]] = mr["value_num"]
            smode = (
                _sampling_mode(
                    src["access_method"], arch["rows_archived"],
                    arch["total_year_rows"],
                )
                if arch else None
            )
            by_fips[fips] = [
                src["dataset_scope"], year, smode,
                arch["rows_archived"] if arch else None,
                src["platform"], safe_portal, base[6],
            ] + [mvals.get(k) for k in _COUNTY_EXPORT_METRIC_KEYS]
        return headers, by_fips
    except sqlite3.Error:
        return headers, {}
    finally:
        conn.close()


def downloadable_counties() -> list:
    """List every non-restricted county with a downloadable per-call 311 archive."""
    conn = _open_readonly()
    if conn is None:
        return []
    try:
        lcy = queries.latest_complete_year()
        rows = conn.execute(
            "SELECT s.source_id, s.county_fips, s.jurisdiction, s.state, "
            "s.access_method, s.api_url, s.dataset_url, s.dataset_name, "
            "s.parse_notes, a.year, a.table_key, a.parquet_path, "
            "a.rows_archived, a.total_year_rows "
            "FROM archives_311 a "
            "JOIN sources_311 s ON s.source_id = a.source_id "
            "WHERE s.place_geoid IS NULL "
            "  AND LENGTH(COALESCE(s.county_fips, '')) = 5 "
            "  AND a.extract_status = 'ok' AND a.parquet_path IS NOT NULL "
            "ORDER BY s.county_fips, "
            "CASE WHEN a.year <= ? THEN 0 ELSE 1 END, a.year DESC",
            (lcy,),
        ).fetchall()
        picked = {}
        for r in rows:
            fips = r["county_fips"]
            if fips in picked:
                continue
            fields = [
                f[0] for f in conn.execute(
                    "SELECT raw_name FROM schema_fields_311 WHERE source_id = ?",
                    (r["source_id"],),
                ).fetchall()
            ]
            if queries.is_redistribution_restricted(dict(r), fields):
                continue
            pqp = Path(r["parquet_path"])
            if not pqp.is_file():
                continue
            picked[fips] = {
                "county_fips": fips,
                "county": r["jurisdiction"],
                "state": r["state"],
                "year": r["year"],
                "rows_archived": r["rows_archived"],
                "total_year_rows": r["total_year_rows"],
                "sampling_mode": _sampling_mode(
                    r["access_method"], r["rows_archived"], r["total_year_rows"],
                ),
            }
        return sorted(
            picked.values(),
            key=lambda c: (c["state"] or "", c["county"] or ""),
        )
    except sqlite3.Error:
        return []
    finally:
        conn.close()


def resolve_county_311_spec(county_fips: str, year: int = None) -> dict:
    """Resolve streaming export spec for one open-data county (or raise 400/403/404)."""
    if not (county_fips.isdigit() and len(county_fips) == 5):
        raise HTTPException(400, "a county FIPS code is 5 digits")
    conn = _open_readonly()
    if conn is None:
        raise HTTPException(404, f"no per-call 311 archive for county {county_fips}")
    try:
        src = conn.execute(
            "SELECT * FROM sources_311 "
            "WHERE county_fips = ? AND place_geoid IS NULL "
            "ORDER BY COALESCE(total_rows, 0) DESC LIMIT 1",
            (county_fips,),
        ).fetchone()
        if src is None:
            raise HTTPException(
                404, f"no per-call 311 archive for county {county_fips}"
            )
        sid = src["source_id"]
        all_fields = [
            r[0] for r in conn.execute(
                "SELECT raw_name FROM schema_fields_311 WHERE source_id = ?",
                (sid,),
            ).fetchall()
        ]
        if queries.is_redistribution_restricted(dict(src), all_fields):
            raise HTTPException(
                403,
                "per-call 311 download disabled for this county pending "
                "upstream publisher redistribution or PII clearance",
            )
        if year is not None:
            arch = conn.execute(
                "SELECT * FROM archives_311 WHERE source_id = ? AND year = ? "
                "AND extract_status = 'ok' AND parquet_path IS NOT NULL "
                "ORDER BY archived_at DESC LIMIT 1",
                (sid, year),
            ).fetchone()
        else:
            lcy = queries.latest_complete_year()
            arch = conn.execute(
                "SELECT * FROM archives_311 WHERE source_id = ? "
                "AND extract_status = 'ok' AND parquet_path IS NOT NULL "
                "ORDER BY CASE WHEN year <= ? THEN 0 ELSE 1 END, year DESC "
                "LIMIT 1",
                (sid, lcy),
            ).fetchone()
        if arch is None or not Path(arch["parquet_path"]).is_file():
            raise HTTPException(
                404, f"no per-call 311 archive for county {county_fips}"
            )
        fields = [
            dict(r) for r in conn.execute(
                "SELECT raw_name, raw_type, canonical_field, field_index "
                "FROM schema_fields_311 "
                "WHERE source_id = ? AND table_key = ? ORDER BY field_index",
                (sid, arch["table_key"]),
            ).fetchall()
        ]
        src_dict = dict(src)
        src_url = src_dict.get("dataset_url") or ""
        attr_val = (
            f"{src_dict['jurisdiction']}, {src_dict.get('state', '')} ({src_url})"
            if src_url else f"{src_dict['jurisdiction']}, {src_dict.get('state', '')}"
        )
        return {
            "parquet_path": Path(arch["parquet_path"]),
            "fields": fields,
            "place_geoid": county_fips,
            "city": src_dict["jurisdiction"],
            "state": src_dict.get("state") or "",
            "year": arch["year"],
            "source_attribution": attr_val[:300],
            "source_meta": src_dict,
        }
    finally:
        conn.close()
