"""
SQLite schema and helpers for the US 311 research database (`us_311.db`),
kept separate from `us_data.db` so 311 discovery, per-year schema drift
inventories, normalization crosswalks and city metrics evolve cleanly.
"""

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from . import metrics

DB_311_PATH = (
    Path(__file__).resolve().parent.parent.parent.parent / "data" / "us_311.db"
)
PARQUET_DIR = DB_311_PATH.parent / "parquet_311"
# Marks a table record that only describes files archived before a publisher
# changed its columns. It is never read from the portal again.
ARCHIVED_COLUMNS = "_until_"

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sources_311 (
    source_id        TEXT PRIMARY KEY,
    jurisdiction     TEXT NOT NULL,
    state            TEXT NOT NULL,
    jurisdiction_type TEXT NOT NULL,
    place_geoid      TEXT,
    county_fips      TEXT,
    voice_311        TEXT,
    voice_311_scope  TEXT,
    voice_311_url    TEXT,
    portal_name      TEXT,
    portal_url       TEXT,
    platform         TEXT NOT NULL,
    access_method    TEXT NOT NULL,
    dataset_scope    TEXT NOT NULL,
    dataset_name     TEXT NOT NULL,
    dataset_url      TEXT NOT NULL,
    api_url          TEXT,
    first_year       INTEGER,
    last_year        INTEGER,
    total_rows       INTEGER,
    discovered_via   TEXT,
    http_status      TEXT,
    parse_notes      TEXT,
    last_checked_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS source_tables_311 (
    source_id        TEXT NOT NULL,
    table_key        TEXT NOT NULL,
    year_label       TEXT NOT NULL,
    table_name       TEXT,
    table_url        TEXT NOT NULL,
    format           TEXT,
    row_count        INTEGER,
    field_count      INTEGER,
    last_modified    TEXT,
    http_status      TEXT,
    notes            TEXT,
    harvested_at     TEXT NOT NULL,
    PRIMARY KEY (source_id, table_key)
);

CREATE TABLE IF NOT EXISTS schema_fields_311 (
    source_id          TEXT NOT NULL,
    table_key          TEXT NOT NULL,
    year_label         TEXT NOT NULL,
    field_index        INTEGER NOT NULL,
    raw_name           TEXT NOT NULL,
    raw_type           TEXT,
    description        TEXT,
    canonical_field    TEXT,
    non_null_rate      REAL,
    distinct_count     INTEGER,
    sample_values_json TEXT,
    PRIMARY KEY (source_id, table_key, raw_name)
);

CREATE TABLE IF NOT EXISTS normalization_map_311 (
    raw_name_norm    TEXT PRIMARY KEY,
    canonical_field  TEXT NOT NULL,
    semantic_group   TEXT NOT NULL,
    rule_note        TEXT
);

CREATE TABLE IF NOT EXISTS category_counts_311 (
    source_id          TEXT NOT NULL,
    year               INTEGER NOT NULL,
    raw_category       TEXT NOT NULL,
    canonical_category TEXT,
    request_count      INTEGER NOT NULL,
    PRIMARY KEY (source_id, year, raw_category)
);

CREATE TABLE IF NOT EXISTS city_metrics_311 (
    place_geoid      TEXT NOT NULL,
    source_id        TEXT NOT NULL,
    year             INTEGER NOT NULL,
    metric_key       TEXT NOT NULL,
    metric_scope     TEXT NOT NULL,
    metric_label     TEXT NOT NULL,
    value_num        REAL,
    value_text       TEXT,
    unit             TEXT,
    sample_n         INTEGER,
    source_url       TEXT,
    PRIMARY KEY (place_geoid, source_id, year, metric_key)
);

CREATE TABLE IF NOT EXISTS field_profiles_311 (
    source_id          TEXT NOT NULL,
    table_key          TEXT NOT NULL,
    year               INTEGER NOT NULL,
    raw_name           TEXT NOT NULL,
    canonical_field    TEXT,
    non_null_count     INTEGER NOT NULL,
    total_rows         INTEGER NOT NULL,
    non_null_rate      REAL,
    distinct_count     INTEGER,
    distinct_capped    INTEGER DEFAULT 0,
    top_values_json    TEXT,
    numeric_stats_json TEXT,
    PRIMARY KEY (source_id, table_key, year, raw_name)
);

CREATE TABLE IF NOT EXISTS archives_311 (
    source_id          TEXT NOT NULL,
    table_key          TEXT NOT NULL,
    year               INTEGER NOT NULL,
    parquet_path       TEXT,
    rows_archived      INTEGER NOT NULL,
    total_year_rows    INTEGER,
    file_bytes         INTEGER,
    is_complete_year   INTEGER DEFAULT 1,
    monthly_loss       REAL,
    extract_status     TEXT NOT NULL,
    notes              TEXT,
    archived_at        TEXT NOT NULL,
    PRIMARY KEY (source_id, table_key, year)
);

CREATE TABLE IF NOT EXISTS county_portals_311 (
    county_fips        TEXT PRIMARY KEY,
    county_name        TEXT NOT NULL,
    state              TEXT NOT NULL,
    website_url        TEXT,
    website_source     TEXT,
    portal_url         TEXT,
    portal_name        TEXT,
    portal_vendor      TEXT,
    voice_311          TEXT,
    open_data_url      TEXT,
    county_311_sid     TEXT,
    http_status        TEXT,
    checked_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS place_portals_311 (
    place_geoid          TEXT PRIMARY KEY,
    name                 TEXT NOT NULL,
    state                TEXT NOT NULL,
    population           INTEGER,
    is_incorporated      INTEGER NOT NULL,
    lsad_name            TEXT,
    county_fips          TEXT,
    county_name          TEXT,
    municipal_url        TEXT,
    municipal_url_source TEXT,
    portal_url           TEXT,
    portal_name          TEXT,
    portal_vendor        TEXT,
    portal_tier          TEXT NOT NULL,
    voice_311            TEXT,
    voice_311_url        TEXT,
    open_data_url        TEXT,
    county_311_source_id TEXT,
    county_portal_url    TEXT,
    county_portal_name   TEXT,
    http_status          TEXT,
    checked_at           TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS refresh_runs_311 (
    run_id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at              TEXT NOT NULL,
    finished_at             TEXT NOT NULL,
    target_years            TEXT NOT NULL,
    schemas_refreshed       INTEGER DEFAULT 0,
    archives_written        INTEGER DEFAULT 0,
    archives_frozen_skipped INTEGER DEFAULT 0,
    archives_failed         INTEGER DEFAULT 0,
    portals_refreshed       INTEGER DEFAULT 0,
    status                  TEXT NOT NULL,
    notes                   TEXT
);

CREATE INDEX IF NOT EXISTS idx_sources_311_geoid
    ON sources_311 (place_geoid);
CREATE INDEX IF NOT EXISTS idx_place_portals_state
    ON place_portals_311 (state, portal_tier);
CREATE INDEX IF NOT EXISTS idx_place_portals_county
    ON place_portals_311 (county_fips);
CREATE INDEX IF NOT EXISTS idx_schema_fields_raw
    ON schema_fields_311 (raw_name);
CREATE INDEX IF NOT EXISTS idx_schema_fields_canon
    ON schema_fields_311 (canonical_field);
CREATE INDEX IF NOT EXISTS idx_city_metrics_geoid
    ON city_metrics_311 (place_geoid, year);
CREATE INDEX IF NOT EXISTS idx_city_metrics_key
    ON city_metrics_311 (metric_key, year);
CREATE INDEX IF NOT EXISTS idx_field_profiles_source
    ON field_profiles_311 (source_id, year);
"""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def connect(path: Path = None) -> sqlite3.Connection:
    """Open (and initialize if needed) the 311 SQLite database."""
    target = Path(path) if path is not None else DB_311_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(target))
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA_SQL)
    columns = {r["name"] for r in conn.execute("PRAGMA table_info(archives_311)")}
    if "monthly_loss" not in columns:
        conn.execute("ALTER TABLE archives_311 ADD COLUMN monthly_loss REAL")
        conn.commit()
    return conn


def upsert_source(conn: sqlite3.Connection, rec: dict) -> None:
    cols = [
        "source_id", "jurisdiction", "state", "jurisdiction_type",
        "place_geoid", "county_fips", "voice_311", "voice_311_scope",
        "voice_311_url", "portal_name", "portal_url", "platform",
        "access_method", "dataset_scope", "dataset_name", "dataset_url",
        "api_url", "first_year", "last_year", "total_rows", "discovered_via",
        "http_status", "parse_notes", "last_checked_at",
    ]
    data = {c: rec.get(c) for c in cols}
    data["last_checked_at"] = data["last_checked_at"] or now_iso()
    placeholders = ", ".join("?" * len(cols))
    updates = ", ".join(f"{c}=excluded.{c}" for c in cols if c != "source_id")
    conn.execute(
        f"INSERT INTO sources_311 ({', '.join(cols)}) VALUES ({placeholders}) "
        f"ON CONFLICT(source_id) DO UPDATE SET {updates}",
        [data[c] for c in cols],
    )


def upsert_table(conn: sqlite3.Connection, rec: dict) -> None:
    cols = [
        "source_id", "table_key", "year_label", "table_name", "table_url",
        "format", "row_count", "field_count", "last_modified", "http_status",
        "notes", "harvested_at",
    ]
    data = {c: rec.get(c) for c in cols}
    data["harvested_at"] = data["harvested_at"] or now_iso()
    placeholders = ", ".join("?" * len(cols))
    updates = ", ".join(
        f"{c}=excluded.{c}" for c in cols
        if c not in ("source_id", "table_key")
    )
    conn.execute(
        f"INSERT INTO source_tables_311 ({', '.join(cols)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(source_id, table_key) DO UPDATE SET {updates}",
        [data[c] for c in cols],
    )


def replace_table_fields(conn: sqlite3.Connection, source_id: str,
                         table_key: str, year_label: str,
                         fields: list) -> None:
    """Replace all harvested schema columns for one (source_id, table_key)."""
    conn.execute(
        "DELETE FROM schema_fields_311 WHERE source_id = ? AND table_key = ?",
        (source_id, table_key),
    )
    rows = []
    hidden = metrics.contact_columns([f["raw_name"] for f in fields])
    for idx, f in enumerate(fields):
        # Samples of a contact column are residents' names, phones and emails.
        samples = None if f["raw_name"] in hidden else f.get("sample_values")
        rows.append((
            source_id, table_key, year_label, idx, f["raw_name"],
            f.get("raw_type"), f.get("description"), f.get("canonical_field"),
            f.get("non_null_rate"), f.get("distinct_count"),
            json.dumps(samples, ensure_ascii=False)
            if samples is not None else None,
        ))
    conn.executemany(
        "INSERT INTO schema_fields_311 ("
        "source_id, table_key, year_label, field_index, raw_name, raw_type, "
        "description, canonical_field, non_null_rate, distinct_count, "
        "sample_values_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )


def replace_city_metrics(conn: sqlite3.Connection, source_id: str, year: int,
                         rows: list) -> None:
    """Replace all computed metrics for one (source_id, year)."""
    conn.execute(
        "DELETE FROM city_metrics_311 WHERE source_id = ? AND year = ?",
        (source_id, year),
    )
    conn.executemany(
        "INSERT INTO city_metrics_311 ("
        "place_geoid, source_id, year, metric_key, metric_scope, metric_label, "
        "value_num, value_text, unit, sample_n, source_url) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                r["place_geoid"], source_id, year, r["metric_key"],
                r["metric_scope"], r["metric_label"], r.get("value_num"),
                r.get("value_text"), r.get("unit"), r.get("sample_n"),
                r.get("source_url"),
            )
            for r in rows
        ],
    )


def replace_category_counts(conn: sqlite3.Connection, source_id: str,
                            year: int, rows: list) -> None:
    """Replace raw/canonical category counts for one (source_id, year)."""
    conn.execute(
        "DELETE FROM category_counts_311 WHERE source_id = ? AND year = ?",
        (source_id, year),
    )
    conn.executemany(
        "INSERT INTO category_counts_311 ("
        "source_id, year, raw_category, canonical_category, request_count) "
        "VALUES (?, ?, ?, ?, ?)",
        [
            (source_id, year, r["raw_category"], r.get("canonical_category"),
             r["request_count"])
            for r in rows
        ],
    )


def replace_field_profiles(conn: sqlite3.Connection, source_id: str,
                           table_key: str, year: int, rows: list) -> None:
    """Replace per-column empirical profiles for one (source_id, table, year)."""
    conn.execute(
        "DELETE FROM field_profiles_311 "
        "WHERE source_id = ? AND table_key = ? AND year = ?",
        (source_id, table_key, year),
    )
    conn.executemany(
        "INSERT INTO field_profiles_311 ("
        "source_id, table_key, year, raw_name, canonical_field, "
        "non_null_count, total_rows, non_null_rate, distinct_count, "
        "distinct_capped, top_values_json, numeric_stats_json) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                source_id, table_key, year, r["raw_name"],
                r.get("canonical_field"), r["non_null_count"], r["total_rows"],
                r.get("non_null_rate"), r.get("distinct_count"),
                1 if r.get("distinct_capped") else 0,
                json.dumps(r["top_values"], ensure_ascii=False)
                if r.get("top_values") is not None else None,
                json.dumps(r["numeric_stats"], ensure_ascii=False)
                if r.get("numeric_stats") is not None else None,
            )
            for r in rows
        ],
    )


def delete_other_tables(conn: sqlite3.Connection, source_id: str,
                        table_key: str, year: int) -> None:
    """Drop a year's archive and profiles that came from another table."""
    for table in ("archives_311", "field_profiles_311"):
        conn.execute(
            f"DELETE FROM {table} "
            "WHERE source_id = ? AND year = ? AND table_key <> ?",
            (source_id, year, table_key),
        )


def upsert_archive(conn: sqlite3.Connection, rec: dict) -> None:
    cols = [
        "source_id", "table_key", "year", "parquet_path", "rows_archived",
        "total_year_rows", "file_bytes", "is_complete_year", "monthly_loss",
        "extract_status", "notes", "archived_at",
    ]
    data = {c: rec.get(c) for c in cols}
    data["archived_at"] = data["archived_at"] or now_iso()
    placeholders = ", ".join("?" * len(cols))
    updates = ", ".join(
        f"{c}=excluded.{c}" for c in cols
        if c not in ("source_id", "table_key", "year")
    )
    conn.execute(
        f"INSERT INTO archives_311 ({', '.join(cols)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(source_id, table_key, year) DO UPDATE SET {updates}",
        [data[c] for c in cols],
    )


def upsert_county_portals(conn: sqlite3.Connection, rows: list) -> None:
    """Bulk upsert county-level 311/government portal metadata."""
    if not rows:
        return
    cols = [
        "county_fips", "county_name", "state", "website_url", "website_source",
        "portal_url", "portal_name", "portal_vendor", "voice_311",
        "open_data_url", "county_311_sid", "http_status", "checked_at",
    ]
    ts = now_iso()
    placeholders = ", ".join("?" * len(cols))
    updates = ", ".join(
        f"{c}=excluded.{c}" for c in cols if c != "county_fips"
    )
    conn.executemany(
        f"INSERT INTO county_portals_311 ({', '.join(cols)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(county_fips) DO UPDATE SET {updates}",
        [[r.get(c) if c != "checked_at" else (r.get(c) or ts) for c in cols]
         for r in rows],
    )


def upsert_place_portals(conn: sqlite3.Connection, rows: list) -> None:
    """Bulk upsert nationwide per-place 311 portal and availability records."""
    if not rows:
        return
    cols = [
        "place_geoid", "name", "state", "population", "is_incorporated",
        "lsad_name", "county_fips", "county_name", "municipal_url",
        "municipal_url_source", "portal_url", "portal_name", "portal_vendor",
        "portal_tier", "voice_311", "voice_311_url", "open_data_url",
        "county_311_source_id", "county_portal_url", "county_portal_name",
        "http_status", "checked_at",
    ]
    ts = now_iso()
    placeholders = ", ".join("?" * len(cols))
    updates = ", ".join(
        f"{c}=excluded.{c}" for c in cols if c != "place_geoid"
    )
    conn.executemany(
        f"INSERT INTO place_portals_311 ({', '.join(cols)}) "
        f"VALUES ({placeholders}) "
        f"ON CONFLICT(place_geoid) DO UPDATE SET {updates}",
        [[r.get(c) if c != "checked_at" else (r.get(c) or ts) for c in cols]
         for r in rows],
    )


def record_refresh_run(conn: sqlite3.Connection, rec: dict) -> None:
    """Append one audit row to `refresh_runs_311`."""
    cols = [
        "started_at", "finished_at", "target_years", "schemas_refreshed",
        "archives_written", "archives_frozen_skipped", "archives_failed",
        "portals_refreshed", "status", "notes",
    ]
    placeholders = ", ".join("?" * len(cols))
    conn.execute(
        f"INSERT INTO refresh_runs_311 ({', '.join(cols)}) "
        f"VALUES ({placeholders})",
        [rec.get(c) for c in cols],
    )


def summary(conn: sqlite3.Connection) -> dict:
    """Quick counts of what is currently harvested in us_311.db."""
    return {
        "sources": conn.execute(
            "SELECT COUNT(*) FROM sources_311").fetchone()[0],
        "tables": conn.execute(
            "SELECT COUNT(*) FROM source_tables_311").fetchone()[0],
        "fields": conn.execute(
            "SELECT COUNT(*) FROM schema_fields_311").fetchone()[0],
        "distinct_raw_fields": conn.execute(
            "SELECT COUNT(DISTINCT LOWER(raw_name)) "
            "FROM schema_fields_311").fetchone()[0],
        "categories": conn.execute(
            "SELECT COUNT(*) FROM category_counts_311").fetchone()[0],
        "metrics": conn.execute(
            "SELECT COUNT(*) FROM city_metrics_311").fetchone()[0],
        "field_profiles": conn.execute(
            "SELECT COUNT(*) FROM field_profiles_311").fetchone()[0],
        "archives": conn.execute(
            "SELECT COUNT(*) FROM archives_311").fetchone()[0],
        "place_portals": conn.execute(
            "SELECT COUNT(*) FROM place_portals_311").fetchone()[0],
        "county_portals": conn.execute(
            "SELECT COUNT(*) FROM county_portals_311").fetchone()[0],
    }
