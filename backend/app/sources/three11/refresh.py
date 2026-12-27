"""
Monthly 311 refresh: bring every active feed up to date without losing data.

Runs out of process through `us-311-refresh.timer`. Everything is built beside
the live files and swapped in at the end, so the site never shows a half-done
refresh:
  1. Copy `us_311.db`, re-read the columns of the tables about to be used, and
     look for yearly tables published since the last run.
  2. Read this year, and last year until it was read 90 days after it ended.
     A pull replaces our file only when it is complete, and requests that a
     feed no longer lists are kept.
  3. Check that no file shrank, record the run in `refresh_runs_311`, and swap
     in the new files and database. The replaced ones stay in `.previous` and
     `us_311.db.previous` until the next run.

The first good run of a month reads every active feed. The other weekly runs
read only feeds that stop listing requests within weeks (`monthly_loss`),
because a monthly visit would miss some, and feeds that failed last time.

`--add city_3710740:2024` reads a chosen year of a feed instead, such as an
older full year when the newest one stops in March.
"""

import argparse
import concurrent.futures
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys

from . import canonical, db, metrics, normalize, schema_harvest, year_files

logger = logging.getLogger(__name__)
WEEKLY_LOSS = 0.15
# With more failures than this a monthly run does not count, and next week's repeats it.
MAX_FAILED_SHARE = 0.2
# Last year is still read for the first time until this month.
LAST_YEAR_UNTIL_MONTH = 4


def plan_run(conn: sqlite3.Connection, now: datetime) -> tuple:
    """("monthly" or "weekly", [(year, source IDs), ...]) for a run at `now`."""
    ids = [r[0] for r in conn.execute(
        "SELECT source_id FROM sources_311 "
        "WHERE dataset_scope IN ('comprehensive_active', 'partial_subset') "
        "ORDER BY source_id")]
    last, kind = now.year - 1, "monthly"
    if conn.execute(
        "SELECT 1 FROM refresh_runs_311 WHERE status = 'ok' "
        "AND notes LIKE 'monthly%' AND started_at >= ?",
        (now.strftime("%Y-%m"),),
    ).fetchone():
        kind = "weekly"
        again = {r[0] for r in conn.execute(
            "SELECT source_id FROM archives_311 "
            "WHERE year >= ? AND monthly_loss > ?", (last, WEEKLY_LOSS))}
        notes = conn.execute(
            "SELECT notes FROM refresh_runs_311 WHERE status = 'ok' "
            "AND notes NOT LIKE 'chosen%' ORDER BY run_id DESC LIMIT 1").fetchone()[0]
        again.update(re.findall(r"(\w+) \d{4}: ", notes))
        ids = [i for i in ids if i in again]
    held = {r[0] for r in conn.execute(
        "SELECT source_id FROM archives_311 "
        "WHERE year = ? AND extract_status = 'ok'", (last,))}
    unfinished = [
        i for i in ids
        if (i in held or now.month <= LAST_YEAR_UNTIL_MONTH)
        and not normalize.is_archive_frozen(conn, i, last, now.year)
    ]
    return kind, [(y, i) for y, i in ((last, unfinished), (now.year, ids)) if i]


def _read_feeds(staging_db, us_data_db, stage_dir, plan, workers,
                preserve_frozen=True) -> dict:
    """Read every planned (year, feeds) into `stage_dir`, retrying failures once."""
    out = {"archives_written": 0, "rows_kept": 0, "failed": {}, "unread": {}}
    for year, ids in plan:
        schemas = schema_harvest.refresh_db_schemas(
            staging_db, only_sources=ids, workers=workers, years=(year,))
        out["unread"].update(schemas["unread"])
        todo = ids
        for _ in range(2):
            res = normalize.run(
                db_path=staging_db, us_db_path=us_data_db, parquet_dir=stage_dir,
                only_sources=todo, workers=workers, target_year=year,
                strict_year=True, preserve_frozen=preserve_frozen)
            out["archives_written"] += res["processed_ok"]
            out["rows_kept"] += res["rows_kept"]
            todo = list(res["failed"])
            if not todo:
                break
        out["failed"].update({f"{i} {year}": res["failed"][i] for i in todo})
    return out


def _check_nothing_lost(live_db: Path, staging_db: Path) -> None:
    """Stop when a year we hold came out smaller, however that happened."""
    held = []
    for path in (live_db, staging_db):
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        held.append({(r[0], r[1]): r[2] for r in conn.execute(
            "SELECT source_id, year, SUM(rows_archived) FROM archives_311 "
            "WHERE extract_status = 'ok' GROUP BY source_id, year")})
        conn.close()
    worse = [k for k, n in held[0].items() if held[1].get(k, 0) < 0.98 * n]
    if worse:
        raise RuntimeError(f"refused to publish: rows were lost in {worse[:5]}")


def _publish(staging_db: Path, live_db: Path, stage_dir: Path, pq_dir: Path) -> None:
    """
    Swap in the new files and then the database; every step is a rename. What
    they replace is kept until the next run, so one refresh can be undone.
    """
    conn = db.connect(staging_db)
    moves = [
        (Path(r[0]), pq_dir / Path(r[0]).name) for r in conn.execute(
            "SELECT parquet_path FROM archives_311 WHERE parquet_path IS NOT NULL")
        if Path(r[0]).parent == stage_dir
    ]
    conn.executemany(
        "UPDATE archives_311 SET parquet_path = ? WHERE parquet_path = ?",
        [(str(new), str(old)) for old, new in moves])
    conn.commit()
    conn.close()
    previous = pq_dir / ".previous"
    shutil.rmtree(previous, ignore_errors=True)
    previous.mkdir()
    shutil.copy2(live_db, live_db.with_suffix(".db.previous"))
    for staged, live in moves:
        if live.exists():
            os.link(live, previous / live.name)
        staged.replace(live)
    os.replace(staging_db, live_db)


def run_refresh(us_data_db: Path, us_311_db: Path, parquet_dir: Path = None,
                workers: int = 4, dry_run: bool = False,
                now: datetime = None, chosen: list = None) -> dict:
    """
    Run one refresh; on any error the live files stay exactly as they were.
    `chosen` replaces its plan with [(year, source IDs), ...].
    """
    now = now or datetime.now(timezone.utc)
    pq_dir = Path(parquet_dir) if parquet_dir else us_311_db.parent / "parquet_311"
    stage_dir, staging_db = pq_dir / ".refresh", us_311_db.with_suffix(".db.staging")
    conn = db.connect(us_311_db)
    kind, plan = ("chosen", chosen) if chosen else plan_run(conn, now)
    conn.close()
    if dry_run or not plan:
        return {"status": "dry_run" if dry_run else "nothing to do",
                "kind": kind, "plan": dict(plan)}

    run = {"started_at": now.isoformat(timespec="seconds"),
           "target_years": ",".join(str(y) for y, _ in plan)}
    # What a killed run left behind; SQLite would apply its journal to the copy.
    shutil.rmtree(stage_dir, ignore_errors=True)
    Path(f"{staging_db}-journal").unlink(missing_ok=True)
    stage_dir.mkdir(parents=True)
    shutil.copy2(us_311_db, staging_db)
    try:
        out = _read_feeds(staging_db, us_data_db, stage_dir, plan, workers,
                          preserve_frozen=not chosen)
        problems = {**{k: f"columns: {v}" for k, v in out["unread"].items()},
                    **out["failed"]}
        planned = sum(len(ids) for _, ids in plan)
        run.update(
            finished_at=db.now_iso(), archives_written=out["archives_written"],
            archives_failed=len(out["failed"]),
            status="partial" if kind == "monthly"
            and len(out["failed"]) > MAX_FAILED_SHARE * planned else "ok",
            notes="; ".join([
                kind, f"{out['rows_kept']} rows no longer listed were kept",
                *(f"{k}: {v}" for k, v in sorted(problems.items())),
            ]))
        conn = db.connect(staging_db)
        db.record_refresh_run(conn, run)
        conn.commit()
        conn.close()
        _check_nothing_lost(us_311_db, staging_db)
        _publish(staging_db, us_311_db, stage_dir, pq_dir)
        return {**run, "kind": kind, "problems": problems}
    except Exception as exc:
        conn = db.connect(us_311_db)
        db.record_refresh_run(conn, {
            **run, "finished_at": db.now_iso(), "status": "failed",
            "notes": f"{kind}; {type(exc).__name__}: {str(exc)[:300]}"})
        conn.commit()
        conn.close()
        raise
    finally:
        staging_db.unlink(missing_ok=True)
        shutil.rmtree(stage_dir, ignore_errors=True)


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
            "monthly_loss": rec["monthly_loss"],
            "extract_status": "ok", "notes": rec["notes"],
            "archived_at": rec["archived_at"],
        })
    conn.commit()


def main(argv=None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Refresh the 311 archive.")
    parser.add_argument(
        "--us-data-db", type=Path, default=db.DB_311_PATH.parent / "us_data.db"
    )
    parser.add_argument("--us-311-db", type=Path, default=db.DB_311_PATH)
    parser.add_argument("--parquet-dir", type=Path, default=db.PARQUET_DIR)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--recompute-parquet", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--add", nargs="+", default=[], metavar="SOURCE_ID:YEAR",
                        help="read only these years of these feeds")
    args = parser.parse_args(argv)
    chosen = {}
    for item in args.add:
        source_id, year = item.split(":")
        chosen.setdefault(int(year), []).append(source_id)
    if args.recompute_parquet:
        res = recompute_from_parquet(
            args.us_311_db, args.us_data_db, workers=args.workers)
    else:
        res = run_refresh(
            us_data_db=args.us_data_db, us_311_db=args.us_311_db,
            parquet_dir=args.parquet_dir, workers=args.workers,
            dry_run=args.dry_run, chosen=sorted(chosen.items()),
        )
    logger.info("311 refresh result: %s", res)
    return int(res.get("status") == "partial")


if __name__ == "__main__":
    sys.exit(main())
