"""
Monthly 311 data & portal refresh runner (history-preserving, atomic DB swap).

Designed to run out-of-process via `us-311-refresh.timer` on the VM so heavy
network/Parquet work never competes with FastAPI request serving:
  1. Copy `us_311.db` to a staging file (`us_311.db.staging`) to avoid writer
     locks on live read-only web traffic.
  2. Re-harvest active row-level schemas (`schema_harvest.harvest_all`) so new
     annual tables (e.g., 2026, 2027) and schema drift are discovered.
  3. Extract:
       - `last_complete_year = now.year - 1` ONLY for active sources where that
         year is not yet frozen (`is_archive_frozen` ensures completed historical
         years such as 2025 are immutable and never overwritten).
       - `current_year = now.year` (when `--include-current-year` is enabled)
         into separate `{source_id}_{current_year}.parquet` files and separate
         `year = current_year` rows, refreshing YTD data monthly without
         touching any frozen prior year.
  4. Refresh failed/uncrawled municipal portal entries (and run a full
     nationwide portal re-crawl on quarterly months Jan/Apr/Jul/Oct).
  5. Record an audit row in `refresh_runs_311`, sanity-check table counts
     against the live DB, and atomically replace `us_311.db`.
"""

import argparse
import concurrent.futures
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import shutil
import sqlite3
import sys

from . import (
    canonical, db, metrics, normalize, portal_discovery, schema_harvest,
    year_files,
)

logger = logging.getLogger(__name__)
ACTIVE_SCOPES = ("comprehensive_active", "partial_subset")


def _active_source_ids(conn: sqlite3.Connection) -> list:
    rows = conn.execute(
        "SELECT source_id FROM sources_311 "
        "WHERE dataset_scope IN ('comprehensive_active', 'partial_subset') "
        "ORDER BY source_id"
    ).fetchall()
    return [r[0] for r in rows]


def _count_table(path: Path, table: str) -> int:
    if not path.exists():
        return 0
    conn = sqlite3.connect(str(path))
    try:
        return conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
    except sqlite3.Error:
        return 0
    finally:
        conn.close()


def run_monthly_refresh(
    us_data_db: Path,
    us_311_db: Path,
    parquet_dir: Path = None,
    include_current_year: bool = True,
    refresh_portals: str = "auto",
    workers: int = 4,
    max_rows: int = None,
    dry_run: bool = False,
) -> dict:
    """Execute one atomic, history-preserving monthly 311 refresh."""
    now = datetime.now(timezone.utc)
    started_at = db.now_iso()
    last_complete = now.year - 1
    current_year = now.year
    target_years = (
        [last_complete, current_year]
        if include_current_year else [last_complete]
    )
    pq_dir = Path(parquet_dir) if parquet_dir else us_311_db.parent / "parquet_311"
    pq_dir.mkdir(parents=True, exist_ok=True)

    staging_db = us_311_db.with_suffix(".db.staging")
    if us_311_db.exists():
        shutil.copy2(us_311_db, staging_db)
    conn = db.connect(staging_db)
    active_ids = _active_source_ids(conn)
    conn.close()

    if dry_run:
        conn = db.connect(staging_db)
        plan = {}
        for yr in target_years:
            frozen = [
                sid for sid in active_ids
                if normalize.is_archive_frozen(conn, sid, yr, current_year)
            ]
            plan[yr] = {
                "active_sources": len(active_ids),
                "frozen_immutable": len(frozen),
                "eligible_to_extract": len(active_ids) - len(frozen),
            }
        conn.close()
        staging_db.unlink(missing_ok=True)
        return {"status": "dry_run", "target_years": target_years, "plan": plan}

    schemas_refreshed = 0
    archives_written = 0
    archives_frozen_skipped = 0
    archives_failed = 0
    portals_refreshed = 0
    notes = []

    try:
        # 1. Refresh schemas for active sources directly from DB metadata
        if active_ids:
            logger.info("Refreshing schemas for %d active 311 sources...", len(active_ids))
            sh_res = schema_harvest.refresh_db_schemas(
                db_path=staging_db, only_sources=active_ids, workers=workers
            )
            schemas_refreshed = int(sh_res.get("refreshed_tables", 0))

        # 2. Extract target years while keeping completed past years immutable
        for yr in target_years:
            logger.info("Running extraction pass for year=%d (preserve_frozen=True)...", yr)
            res = normalize.run(
                db_path=staging_db,
                us_db_path=us_data_db,
                parquet_dir=pq_dir,
                only_sources=active_ids,
                max_rows=max_rows,
                workers=workers,
                write_parquet=True,
                target_year=yr,
                strict_year=True,
                preserve_frozen=True,
            )
            archives_written += int(res.get("processed_ok", 0))
            archives_frozen_skipped += int(res.get("frozen_skipped", 0))
            archives_failed += int(res.get("processed_err", 0))
            notes.append(
                f"yr={yr}:ok={res.get('processed_ok', 0)},"
                f"frozen={res.get('frozen_skipped', 0)},"
                f"skip={res.get('processed_skipped', 0)},"
                f"err={res.get('processed_err', 0)}"
            )

        # 3. Portal refresh: quarterly full re-crawl or on explicit request
        do_full_portals = (
            refresh_portals == "full"
            or (refresh_portals == "auto" and now.month in (1, 4, 7, 10))
        )
        if do_full_portals and us_data_db.exists():
            logger.info("Running quarterly nationwide 32k-place portal refresh...")
            pd_res = portal_discovery.run_discovery(
                us_data_db=us_data_db,
                us_311_db=staging_db,
                concurrency=80,
                resume=False,
            )
            portals_refreshed = int(pd_res.get("total_places", 0))
            notes.append(f"portals_full={portals_refreshed}")

        # 4. Record audit row and verify staging DB integrity before atomic swap
        finished_at = db.now_iso()
        conn = db.connect(staging_db)
        db.record_refresh_run(conn, {
            "started_at": started_at,
            "finished_at": finished_at,
            "target_years": ",".join(str(y) for y in target_years),
            "schemas_refreshed": schemas_refreshed,
            "archives_written": archives_written,
            "archives_frozen_skipped": archives_frozen_skipped,
            "archives_failed": archives_failed,
            "portals_refreshed": portals_refreshed,
            "status": "ok",
            "notes": "; ".join(notes),
        })
        conn.commit()
        conn.close()

        live_sources = _count_table(us_311_db, "sources_311")
        stage_sources = _count_table(staging_db, "sources_311")
        live_archives = _count_table(us_311_db, "archives_311")
        stage_archives = _count_table(staging_db, "archives_311")
        if stage_sources < live_sources or stage_archives < live_archives:
            raise RuntimeError(
                f"Staging sanity check failed: sources {stage_sources}<{live_sources} "
                f"or archives {stage_archives}<{live_archives}"
            )

        os.replace(staging_db, us_311_db)
        logger.info("Atomically swapped staging DB into %s", us_311_db)
        return {
            "status": "ok",
            "target_years": target_years,
            "schemas_refreshed": schemas_refreshed,
            "archives_written": archives_written,
            "archives_frozen_skipped": archives_frozen_skipped,
            "archives_failed": archives_failed,
            "portals_refreshed": portals_refreshed,
            "notes": "; ".join(notes),
        }
    except Exception:
        staging_db.unlink(missing_ok=True)
        raise


def _recompute_file(path: Path, fields: list, year: int, taken: set) -> list:
    """
    Recompute one archive, first purging contact columns and splitting a file
    that mixes years. Returns [(year, path, accumulator), ...].
    """
    year_files.drop_contact_columns(path)
    counts = year_files.years_in_file(path, fields)
    files = {year: (path, None)}
    if year_files.holds_other_years(counts, year):
        whole = path.parent / "whole_tables" / path.name
        whole.parent.mkdir(exist_ok=True)
        path.replace(whole)
        counts = {y: n for y, n in counts.items() if y not in taken}
        files = year_files.split_file(whole, fields, counts, path.parent)
    return [
        (yr, out, year_files.accumulate(out, fields))
        for yr, (out, _) in files.items()
    ]


def recompute_from_parquet(db_path=None, us_db_path=None,
                           only_sources=None, workers: int = 1) -> dict:
    """Re-apply canonical rules and recompute metrics from local Parquet."""
    conn = db.connect(db_path)
    pops = normalize.load_place_populations(us_db_path)
    conn.execute("DELETE FROM normalization_map_311")
    for sid, tkey, raw in conn.execute(
        "SELECT source_id, table_key, raw_name FROM schema_fields_311"
    ).fetchall():
        canon, _, _ = canonical.normalize_field_name(raw)
        conn.execute(
            "UPDATE schema_fields_311 SET canonical_field = ? "
            "WHERE source_id = ? AND table_key = ? AND raw_name = ?",
            (canon, sid, tkey, raw),
        )
    schema_harvest.seed_normalization_map(conn)
    conn.commit()

    rows = [
        dict(r) for r in conn.execute(
            "SELECT a.*, s.place_geoid, s.county_fips, s.dataset_url, "
            "s.jurisdiction FROM archives_311 a "
            "JOIN sources_311 s ON s.source_id = a.source_id "
            "WHERE a.extract_status = 'ok' AND a.parquet_path IS NOT NULL"
        ).fetchall()
    ]
    if only_sources:
        wanted = set(only_sources)
        rows = [r for r in rows if r["source_id"] in wanted]
    rows = [r for r in rows if Path(r["parquet_path"]).exists()]
    years_by_source = {}
    for rec in rows:
        years_by_source.setdefault(rec["source_id"], set()).add(rec["year"])

    recomputed = 0
    with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as pool:
        futures = {}
        for rec in rows if metrics.pq is not None else ():
            fields = [
                dict(r) for r in conn.execute(
                    "SELECT * FROM schema_fields_311 "
                    "WHERE source_id = ? AND table_key = ? ORDER BY field_index",
                    (rec["source_id"], rec["table_key"]),
                ).fetchall()
            ]
            futures[pool.submit(
                _recompute_file, Path(rec["parquet_path"]), fields, rec["year"],
                years_by_source[rec["source_id"]] - {rec["year"]},
            )] = rec
        for future in concurrent.futures.as_completed(futures):
            _store_recomputed(conn, futures[future], future.result(), pops)
            recomputed += 1

    out = db.summary(conn)
    out["recomputed"] = recomputed
    conn.close()
    return out


def _store_recomputed(conn, rec: dict, results: list, pops: dict) -> None:
    """Replace one archive's rows with its recomputed (or split) years."""
    sid, key = rec["source_id"], rec["table_key"]
    geo_key = (
        rec["place_geoid"]
        or (f"county:{rec['county_fips']}" if rec.get("county_fips") else sid)
    )
    if [yr for yr, _, _ in results] != [rec["year"]]:
        for table in ("city_metrics_311", "category_counts_311",
                      "field_profiles_311", "archives_311"):
            conn.execute(
                f"DELETE FROM {table} WHERE source_id = ? AND year = ?",
                (sid, rec["year"]),
            )
    for year, path, acc in results:
        split = year != rec["year"] or len(results) > 1
        total = acc.total_rows if split else max(
            rec["total_year_rows"] or 0, acc.total_rows)
        m_rows, c_rows, p_rows = acc.finalize(
            place_geoid=geo_key, source_url=rec["dataset_url"],
            population=pops.get(rec.get("place_geoid")), exact_total_rows=total,
        )
        db.replace_city_metrics(conn, sid, year, m_rows)
        db.replace_category_counts(conn, sid, year, c_rows)
        db.replace_field_profiles(conn, sid, key, year, p_rows)
        db.upsert_archive(conn, {
            "source_id": sid, "table_key": key, "year": year,
            "parquet_path": str(path), "rows_archived": acc.total_rows,
            "total_year_rows": total, "file_bytes": path.stat().st_size,
            "is_complete_year": year_files.is_whole_year(acc, rec["archived_at"]),
            "extract_status": "ok", "notes": rec["notes"],
            "archived_at": rec["archived_at"],
        })
    conn.commit()


def main(argv=None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(
        description="Monthly history-preserving 311 data & portal refresh."
    )
    parser.add_argument(
        "--us-data-db", type=Path, default=db.DB_311_PATH.parent / "us_data.db"
    )
    parser.add_argument("--us-311-db", type=Path, default=db.DB_311_PATH)
    parser.add_argument("--parquet-dir", type=Path, default=db.PARQUET_DIR)
    parser.add_argument("--no-current-year", action="store_true")
    parser.add_argument(
        "--refresh-portals", choices=("auto", "full", "skip"), default="auto"
    )
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--max-rows", type=int, default=0, help="0 = uncapped")
    parser.add_argument("--recompute-parquet", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.recompute_parquet:
        res = recompute_from_parquet(
            args.us_311_db, args.us_data_db, workers=args.workers)
    else:
        res = run_monthly_refresh(
            us_data_db=args.us_data_db,
            us_311_db=args.us_311_db,
            parquet_dir=args.parquet_dir,
            include_current_year=not args.no_current_year,
            refresh_portals=args.refresh_portals,
            workers=args.workers,
            max_rows=args.max_rows or None,
            dry_run=args.dry_run,
        )
    logger.info("311 refresh result: %s", res)
    return 0


if __name__ == "__main__":
    sys.exit(main())
