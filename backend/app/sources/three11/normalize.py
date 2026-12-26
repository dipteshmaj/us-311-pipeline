"""Streaming 311 row extractor, normalizer, and Zstandard Parquet archiver."""

import argparse
import concurrent.futures
import datetime
import json
import logging
from pathlib import Path
import re
import sqlite3
import threading

from . import db, metrics, year_files
from .portal_rows import (
    MIN_YEAR_ROWS, NO_ROWS, default_target_years, read_table,
)

logger = logging.getLogger(__name__)

# A pull must hold this share of the rows the portal counted. Requests can be
# removed while we page through a live table, so an exact match is too strict.
COMPLETE_SHARE = 0.995
_MERGE_LOCK = threading.Lock()  # one merge at a time keeps memory bounded


def is_archive_frozen(conn: sqlite3.Connection, source_id: str, year: int,
                      current_year: int = None) -> bool:
    """
    True when `(source_id, year)` is a completed past calendar year whose
    archive was captured after >=90 days of post-year-end follow-up maturation
    (on or after April 1 of `year + 1`) and whose Parquet exists on disk.
    Frozen archives are immutable and never overwritten.
    """
    cy = current_year or datetime.datetime.now(datetime.timezone.utc).year
    if not year or year >= cy:
        return False
    row = conn.execute(
        "SELECT parquet_path, file_bytes, archived_at FROM archives_311 "
        "WHERE source_id = ? AND year = ? AND extract_status = 'ok' "
        "ORDER BY archived_at DESC LIMIT 1",
        (source_id, year),
    ).fetchone()
    if row is None:
        return False
    archived_at = row[2] or ""
    if archived_at < f"{year + 1}-04-01":
        return False
    pq_path = Path(row[0]) if row[0] else None
    return bool(pq_path and pq_path.exists() and (row[1] or 0) > 0)


def load_place_populations(us_db_path) -> dict:
    """Load {place_geoid: population} from the latest imported acs5_place_* table."""
    if not us_db_path or not Path(us_db_path).exists():
        return {}
    conn = sqlite3.connect(str(us_db_path))
    try:
        tbl_row = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' "
            "AND name LIKE 'acs5_place_%' ORDER BY name DESC LIMIT 1"
        ).fetchone()
        if not tbl_row:
            return {}
        tbl = tbl_row[0]
        rows = conn.execute(
            f'SELECT place_geoid, population FROM "{tbl}" '
            "WHERE population IS NOT NULL AND population > 0"
        ).fetchall()
        return {str(r[0]): float(r[1]) for r in rows}
    except sqlite3.Error as exc:
        logger.warning("Could not load place populations: %s", exc)
        return {}
    finally:
        conn.close()


def pick_target_table(tables: list, target_year: int = None,
                      strict_year: bool = False):
    """Select the best data table for `target_year` (default: latest complete year)."""
    cy = datetime.datetime.now(datetime.timezone.utc).year
    wanted = target_year or (cy - 1)
    wanted_s = str(wanted)

    usable = [
        t for t in tables
        if "codebook" not in (t.get("table_name") or "").lower()
        and "dictionary" not in (t.get("table_name") or "").lower()
    ]
    if not usable:
        return None if strict_year else tables[0]

    def _label(tbl):
        yr = (tbl["year_label"] or "").strip().lower()
        if re.fullmatch(r"20\d{2}", yr) and not year_files.finished_year(tbl):
            return "still growing"
        return yr

    if strict_year:
        matching = []
        for tbl in usable:
            yr = _label(tbl)
            if yr == wanted_s or any(
                tok in yr for tok in ("present", "current", "all", wanted_s)
            ):
                matching.append(tbl)
            elif not re.fullmatch(r"20\d{2}", yr) and not re.search(
                r"20\d{2}\s*[-–]\s*20\d{2}", yr
            ):
                matching.append(tbl)
            else:
                m = re.search(r"(20\d{2})\s*[-–]\s*(20\d{2})", yr)
                if m and int(m.group(1)) <= wanted <= int(m.group(2)):
                    matching.append(tbl)
        if not matching:
            return None
        usable = matching

    def _rank(tbl):
        yr = _label(tbl)
        rc = tbl["row_count"] or 0
        if yr == wanted_s:
            return (0, -rc)
        if any(tok in yr for tok in ("present", "current", "all", wanted_s)):
            return (1, -rc)
        if re.fullmatch(r"20\d{2}", yr):
            y_int = int(yr)
            if y_int < wanted:
                return (2, -y_int, -rc)
            return (4, y_int, -rc)
        return (3, -rc)

    best = sorted(usable, key=_rank)[0]
    if _label(best) == "still growing":
        return {**best, "year_label": "all"}
    return best


def tables_to_read(source_id: str, tables: list, year: int = None,
                   strict_year: bool = False) -> list:
    """The tables that together hold `year` for one feed; [] when none does."""
    parts = year_files.tables_for_year(
        source_id, year or default_target_years()[0], tables)
    if not parts:
        best = pick_target_table(tables, target_year=year, strict_year=strict_year)
        parts = [best] if best else []
    where = year_files.ROW_FILTERS.get(source_id)
    return [{**t, "row_filter": where} for t in parts] if where else parts


def _discard(paths) -> None:
    for path in paths:
        path.unlink(missing_ok=True)


def _read_parts(source_row, parts, fields_by_table, stem, max_rows,
                target_year, write_parquet) -> tuple:
    """
    Read the tables that hold one year, each into its own file. Returns
    (files, accumulator, year, total rows, error); an error leaves no files.
    """
    files, acc, year, exact_total = [], None, None, 0
    for idx, part in enumerate(parts):
        files.append(stem.with_name(f"{stem.name}_tmp{idx}.parquet"))
        acc, year, total, err = read_table(
            source_row, part, fields_by_table[part["table_key"]],
            files[-1] if write_parquet else None, max_rows, target_year)
        if len(parts) > 1 and (err or "").startswith(NO_ROWS):
            err = None  # one of several files may have little for this year
        if not (err or max_rows) and acc.total_rows < COMPLETE_SHARE * (total or 0):
            err = f"incomplete: {acc.total_rows} of {total} rows"
        if err:
            _discard(files)
            return [], acc, year, total or 0, err
        exact_total += max(total or 0, acc.total_rows)
    return files, acc, year, exact_total, None


def _keep_dropped_rows(path, fields, previous, year) -> tuple:
    """
    Add the requests that only our previous file still has to the new one.
    Returns (rows added, error); an error means the previous file is better.
    """
    old = (Path(previous["parquet_path"]), previous["fields"])
    with _MERGE_LOCK:
        mask = year_files.dropped_rows((path, fields), old)
        added = mask.true_count if mask is not None else 0
        rows = year_files.pq.ParquetFile(str(path)).metadata.num_rows + added
        if rows < 0.98 * previous["rows_archived"]:
            return 0, f"only {rows} rows; kept the file with {previous['rows_archived']}"
        if added:
            merged = path.with_name(f"{path.stem}_merged.parquet")
            year_files.write_year([(path, fields), old], year, merged, mask)
            merged.replace(path)
        return added, None


def _monthly_loss(dropped: int, previous: dict) -> float:
    """Share of our earlier rows that a feed stops listing within 30 days."""
    age = datetime.datetime.now(datetime.timezone.utc) - (
        datetime.datetime.fromisoformat(previous["archived_at"]))
    days = max(age.total_seconds() / 86400.0, 1.0)
    return min(dropped / max(previous["rows_archived"], 1) * 30.0 / days, 1.0)


def process_source(source_row: dict, tables: list, fields_by_table: dict,
                   parquet_dir: Path, population, max_rows: int,
                   write_parquet: bool, target_year: int = None,
                   strict_year: bool = False, previous: dict = None) -> dict:
    """
    Extract, archive, and compute normalized metrics for one jurisdiction.

    `previous` is the archive we already hold for the same year: requests it
    has and the feed no longer lists are kept, and it wins over a worse pull.
    """
    sid = source_row["source_id"]
    usable = [t for t in tables if fields_by_table.get(t["table_key"])]

    def _failed(status, error, year=target_year, total=0, table_key=None):
        return {"source_id": sid, "table_key": table_key, "year": year,
                "status": status, "error": error, "rows": 0, "exact_total": total}

    parts = tables_to_read(sid, usable, target_year, strict_year) if usable else []
    if not parts:
        return _failed("skipped", f"no table for {target_year}" if usable else "no schema",
                       target_year if usable else None)
    tkey, fields = parts[0]["table_key"], fields_by_table[parts[0]["table_key"]]
    if strict_year and not year_files.finished_year(parts[0]) and (
            "created_at" not in metrics.choose_canonical_columns(fields)):
        return _failed("skipped", "no request dates", table_key=tkey)
    if len(parts) > 1 or parts[0]["year_label"] == "all":
        target_year = target_year or default_target_years()[0]

    files, acc, year, exact_total, err = _read_parts(
        source_row, parts, fields_by_table,
        parquet_dir / f"{sid}_{target_year or 'latest'}",
        max_rows, target_year, write_parquet)
    if err or acc.total_rows == 0:
        _discard(files)
        nothing = strict_year and (err or "").startswith((NO_ROWS, "table year"))
        return _failed("skipped" if nothing else "error", err or "0 rows extracted",
                       year, exact_total, tkey)
    year = target_year or year or default_target_years()[0]

    dropped, loss = 0, None
    if files and files[0].exists():
        joined = [(p, fields_by_table[t["table_key"]])
                  for p, t in zip(files, parts) if p.exists()]
        counts = year_files.years_in_file(*joined[0])
        mixed = len(joined) > 1 or year_files.holds_other_years(counts, year)
        if mixed:
            one_year = parquet_dir / f"{sid}_{year}_one_year.parquet"
            exact_total = year_files.write_year(joined, year, one_year)
            _discard(files)
            one_year.replace(files[0])
            acc = year_files.accumulate(files[0], fields)
            if exact_total < MIN_YEAR_ROWS:
                err = f"{NO_ROWS} {year}"
        if previous and not err:
            dropped, err = _keep_dropped_rows(files[0], fields, previous, year)
            loss = _monthly_loss(dropped, previous)
        if err:
            _discard(files)
            return _failed("skipped" if err.startswith(NO_ROWS) else "error",
                           err, year, exact_total, tkey)
        if dropped:  # they are the last rows of the file
            acc = year_files.accumulate(files[0], fields, None if max_rows else acc)
            exact_total = acc.total_rows

    file_bytes, final_pq = 0, None
    if files and files[0].exists():
        final_pq = parquet_dir / f"{sid}_{year}.parquet"
        files[0].replace(final_pq)
        file_bytes = final_pq.stat().st_size

    geo_key = (source_row["place_geoid"]
               or (f"county:{source_row['county_fips']}" if source_row.get("county_fips") else sid))
    metric_rows, cat_rows, prof_rows = acc.finalize(
        place_geoid=geo_key, source_url=source_row["dataset_url"], population=population,
        exact_total_rows=exact_total if exact_total >= acc.total_rows else None,
    )
    return {
        "source_id": sid, "table_key": tkey, "year": year, "status": "ok", "error": None,
        "rows": acc.total_rows, "exact_total": max(exact_total or 0, acc.total_rows),
        "parquet_path": str(final_pq) if final_pq else None, "file_bytes": file_bytes,
        "is_complete_year": year_files.is_whole_year(acc, db.now_iso()),
        "dropped": dropped, "monthly_loss": loss,
        "metrics": metric_rows, "categories": cat_rows, "profiles": prof_rows,
    }


def _archives_of_year(conn, year, fields_by_src: dict) -> dict:
    """{source_id: archive with its column list} for files we hold for a year."""
    out = {}
    for r in conn.execute(
        "SELECT * FROM archives_311 WHERE year = ? AND extract_status = 'ok' "
        "AND parquet_path IS NOT NULL ORDER BY archived_at", (year,)
    ):
        rec = dict(r)
        rec["fields"] = fields_by_src.get(r["source_id"], {}).get(r["table_key"], [])
        if Path(rec["parquet_path"]).exists():
            out[r["source_id"]] = rec
    return out


def run(db_path=None, us_db_path=None, parquet_dir=None, only_sources=None,
        skip_existing=False, max_rows=None, workers=6,
        write_parquet=True, target_year: int = None,
        strict_year: bool = False, preserve_frozen: bool = True) -> dict:
    """Run Phase 2 extraction & normalization across harvested sources."""
    conn = db.connect(db_path)
    pq_dir = Path(parquet_dir) if parquet_dir else db.PARQUET_DIR
    pops = load_place_populations(us_db_path)

    sources = [dict(r) for r in conn.execute("SELECT * FROM sources_311 ORDER BY source_id")]
    if only_sources:
        wanted = set(only_sources)
        sources = [s for s in sources if s["source_id"] in wanted]
    if skip_existing:
        done = {
            r[0] for r in conn.execute(
                "SELECT DISTINCT source_id FROM archives_311 WHERE extract_status = 'ok'"
            )
        }
        sources = [s for s in sources if s["source_id"] not in done]

    frozen_skipped = 0
    if preserve_frozen and target_year is not None:
        kept_sources = []
        for s in sources:
            if is_archive_frozen(conn, s["source_id"], target_year):
                frozen_skipped += 1
            else:
                kept_sources.append(s)
        sources = kept_sources

    tables_by_src, fields_by_src = {}, {}
    for r in conn.execute("SELECT * FROM source_tables_311"):
        if db.ARCHIVED_COLUMNS not in r["table_key"]:
            tables_by_src.setdefault(r["source_id"], []).append(dict(r))
    for r in conn.execute("SELECT * FROM schema_fields_311 ORDER BY field_index"):
        fields_by_src.setdefault(r["source_id"], {}).setdefault(
            r["table_key"], []
        ).append(dict(r))

    held = _archives_of_year(conn, target_year, fields_by_src) if target_year else {}
    ok_n = skipped_n = total_rows = total_bytes = dropped_n = 0
    failed = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {
            pool.submit(
                process_source, s, tables_by_src.get(s["source_id"], []),
                fields_by_src.get(s["source_id"], {}), pq_dir,
                pops.get(s.get("place_geoid")), max_rows, write_parquet,
                target_year, strict_year, held.get(s["source_id"]),
            ): s
            for s in sources
        }
        for fut in concurrent.futures.as_completed(futs):
            src = futs[fut]
            sid = src["source_id"]
            try:
                res = fut.result()
            except Exception as exc:  # one bad feed must not stop the others
                res = {"status": "error", "error": f"{type(exc).__name__}: {exc}"[:200]}
            if res["status"] == "ok":
                if preserve_frozen and is_archive_frozen(conn, sid, res["year"]):
                    frozen_skipped += 1
                    continue
                ok_n += 1
                dropped_n += res["dropped"]
                total_rows += res["rows"]
                total_bytes += res["file_bytes"] or 0
                db.delete_other_tables(conn, sid, res["table_key"], res["year"])
                db.replace_city_metrics(conn, sid, res["year"], res["metrics"])
                db.replace_category_counts(conn, sid, res["year"], res["categories"])
                db.replace_field_profiles(
                    conn, sid, res["table_key"], res["year"], res["profiles"]
                )
                db.upsert_archive(conn, {
                    "source_id": sid, "table_key": res["table_key"], "year": res["year"],
                    "parquet_path": res["parquet_path"], "rows_archived": res["rows"],
                    "total_year_rows": res["exact_total"], "file_bytes": res["file_bytes"],
                    "is_complete_year": res["is_complete_year"], "extract_status": "ok",
                    "monthly_loss": res["monthly_loss"], "notes": res.get("error"),
                })
                conn.commit()
                logger.info(
                    "OK %-16s %-22s yr=%s rows=%d (%d no longer listed) pq=%.2fMB",
                    sid, src["jurisdiction"][:22], res["year"], res["rows"],
                    res["dropped"], (res["file_bytes"] or 0) / 1e6,
                )
            elif res["status"] == "skipped" and strict_year:
                skipped_n += 1
                logger.info("SKIP %-16s %-22s %s", sid, src["jurisdiction"][:22], res["error"])
            elif sid in held:
                failed[sid] = res["error"]
                logger.warning("KEPT %-16s %-22s %s", sid, src["jurisdiction"][:22], res["error"])
            else:
                failed[sid] = res["error"]
                db.upsert_archive(conn, {
                    "source_id": sid, "table_key": res.get("table_key") or "none",
                    "year": res.get("year") or 0, "parquet_path": None,
                    "rows_archived": 0, "total_year_rows": res.get("exact_total") or 0,
                    "file_bytes": 0, "is_complete_year": 0,
                    "extract_status": res["status"], "notes": res.get("error"),
                })
                conn.commit()
                logger.warning("FAIL %-16s %-22s %s", sid, src["jurisdiction"][:22], res.get("error"))

    out = {
        **db.summary(conn),
        "processed_ok": ok_n, "processed_err": len(failed), "failed": failed,
        "rows_kept": dropped_n,
        "processed_skipped": skipped_n, "frozen_skipped": frozen_skipped,
        "rows_archived": total_rows, "parquet_mb": round(total_bytes / 1e6, 2),
    }
    conn.close()
    return out


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    ap = argparse.ArgumentParser(description="Extract & normalize US 311 metrics + Parquet archives.")
    for flg in ("--db", "--us-db", "--parquet-dir"):
        ap.add_argument(flg, default=None)
    for flg in ("--skip-existing", "--no-parquet"):
        ap.add_argument(flg, action="store_true")
    ap.add_argument("--source", action="append")
    ap.add_argument("--target-year", type=int, default=None)
    ap.add_argument("--max-rows", type=int, default=0, help="0 = uncapped")
    ap.add_argument("--workers", type=int, default=6)
    a = ap.parse_args()
    print(json.dumps(run(a.db, a.us_db, a.parquet_dir, a.source, a.skip_existing,
                         a.max_rows or None, a.workers, not a.no_parquet,
                         target_year=a.target_year), indent=2))


if __name__ == "__main__":
    main()
