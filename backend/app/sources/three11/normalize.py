"""Streaming 311 row extractor, normalizer, and Zstandard Parquet archiver."""

import argparse
import concurrent.futures
import csv
import datetime
import gzip
import io
import json
import logging
from pathlib import Path
import re
import sqlite3
import tempfile
import time
import urllib.parse
import zipfile

import httpx

from . import canonical, db, metrics, open311, year_files

logger = logging.getLogger(__name__)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
}
TIMEOUT = httpx.Timeout(120.0, connect=20.0)
MIN_YEAR_ROWS = 25
CHUNK_SIZE = 10_000


def default_target_years(ref_year: int = None) -> tuple:
    """Dynamic year probe order: latest complete calendar year first, then current."""
    cy = ref_year or datetime.datetime.now(datetime.timezone.utc).year
    prev = cy - 1
    return (prev, prev - 1, prev - 2, prev - 3, cy)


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


def _iso_from_ms(val):
    if val is None or isinstance(val, bool):
        return val
    if isinstance(val, (int, float)) and abs(val) > 1e10:
        try:
            dt = datetime.datetime.fromtimestamp(
                val / 1000.0, tz=datetime.timezone.utc
            )
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        except (OverflowError, OSError, ValueError):
            return val
    return val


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

    if strict_year:
        matching = []
        for tbl in usable:
            yr = (tbl["year_label"] or "").strip().lower()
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
        yr = (tbl["year_label"] or "").strip().lower()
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

    return sorted(usable, key=_rank)[0]


def _socrata_base_and_id(table_url: str):
    m = re.match(
        r"^(https?://[^/]+)/api/views/([a-z0-9]{4}-[a-z0-9]{4})",
        table_url,
    )
    if not m:
        return None, None
    return m.group(1), m.group(2)


def _socrata_where_for_year(col: str, raw_type: str, year: int) -> str:
    if (raw_type or "").lower() in (
        "calendar_date", "floating_timestamp", "date", "timestamp",
    ):
        return (
            f"{col} >= '{year}-01-01T00:00:00' "
            f"AND {col} < '{year + 1}-01-01T00:00:00'"
        )
    return f"({col} LIKE '{year}%' OR {col} LIKE '%/{year}%')"


def _csv_lines_no_bom(resp):
    first = True
    for line in resp.iter_lines():
        if first:
            first = False
            if line.startswith("\ufeff"):
                line = line[1:]
        yield line


def _socrata_override_categories(client, res_base, cat_col, where_clause, acc):
    params = {
        "$select": f"{cat_col}, count(*) AS n",
        "$group": cat_col,
        "$order": "n DESC",
        "$limit": "1000",
    }
    if where_clause:
        params["$where"] = where_clause
    try:
        r = client.get(f"{res_base}.json", params=params)
        if r.status_code != 200:
            return
        data = r.json()
        if not data:
            return
        acc.raw_categories.clear()
        acc.canonical_categories.clear()
        for item in data:
            cat = str(item.get(cat_col) or "").strip()
            cnt = int(item.get("n") or 0)
            if cat and cnt > 0:
                acc.raw_categories[cat[:150]] = cnt
                acc.canonical_categories[
                    canonical.normalize_category(cat)
                ] += cnt
    except httpx.HTTPError:
        return


def _get_with_retry(client, url: str, params: dict = None):
    """GET with up to 3 attempts on transient network or 5xx errors."""
    last = None
    for attempt in range(3):
        try:
            last = client.get(url, params=params)
            if last.status_code == 200 or (last.status_code < 500 or attempt == 2):
                return last
            time.sleep(2 ** attempt)
        except httpx.HTTPError:
            last = None
            if attempt < 2:
                time.sleep(2 ** attempt)
    return last


def _socrata_stream_slice(client, res_base, where_clause, order_col, limit_n,
                          acc, writer) -> int:
    page_size, offset, fetched = 50_000, 0, 0
    while limit_n is None or fetched < limit_n:
        lim = page_size if limit_n is None else min(page_size, limit_n - fetched)
        params = {"$limit": str(lim), "$offset": str(offset), "$order": order_col}
        if where_clause:
            params["$where"] = where_clause
        page_n, got_ok = 0, False
        for attempt in range(3):
            try:
                with client.stream("GET", f"{res_base}.csv", params=params) as resp:
                    if resp.status_code != 200:
                        if resp.status_code >= 500 and attempt < 2:
                            time.sleep(2 ** attempt)
                            continue
                        break
                    chunk = []
                    for row in csv.DictReader(_csv_lines_no_bom(resp)):
                        chunk.append(row)
                        page_n += 1
                        fetched += 1
                        if len(chunk) >= CHUNK_SIZE:
                            acc.add_rows(chunk)
                            writer.write_rows(chunk)
                            chunk = []
                    if chunk:
                        acc.add_rows(chunk)
                        writer.write_rows(chunk)
                    got_ok = True
                    break
            except httpx.HTTPError:
                if page_n == 0 and attempt < 2:
                    time.sleep(2 ** attempt)
                    continue
                break
        if not got_ok or page_n < lim:
            break
        offset += page_n
    return fetched


def _extract_socrata(client, table, fields, acc, writer, max_rows,
                     target_year: int = None):
    host, view_id = _socrata_base_and_id(table["table_url"])
    if not host:
        return None, 0, "unparsed socrata URL"
    res_base = f"{host}/resource/{view_id}"
    created_col = acc.slots.get("created_at")
    ftype_map = {f["raw_name"]: f.get("raw_type") or "" for f in fields}

    year_order = (target_year,) if target_year else default_target_years()
    fallback_yr = target_year or year_order[0]
    chosen_year = None
    where_clause = None
    exact_total = None
    yr_lbl = (table["year_label"] or "").strip()
    if re.fullmatch(r"20\d{2}", yr_lbl):
        chosen_year = int(yr_lbl)
        if target_year and chosen_year != target_year:
            return chosen_year, 0, f"table year {chosen_year} != {target_year}"
        r = client.get(f"{res_base}.json?$select=count(*)")
        if r.status_code == 200 and r.json():
            exact_total = int(list(r.json()[0].values())[0])
    elif created_col:
        for yr in year_order:
            wc = _socrata_where_for_year(
                created_col, ftype_map.get(created_col, ""), yr
            )
            r = client.get(
                f"{res_base}.json",
                params={"$select": "count(*)", "$where": wc},
            )
            if r.status_code == 200 and r.json():
                cnt = int(list(r.json()[0].values())[0])
                if cnt >= MIN_YEAR_ROWS:
                    chosen_year = yr
                    where_clause = wc
                    exact_total = cnt
                    break
        if target_year and chosen_year is None:
            return target_year, 0, f"no rows for {target_year}"

    order_col = f"{created_col} ASC, :id" if created_col else ":id"
    is_dt = (ftype_map.get(created_col, "")).lower() in (
        "calendar_date", "floating_timestamp", "date", "timestamp",
    )
    can_stratify = bool(chosen_year and created_col and is_dt)
    use_monthly = bool(
        exact_total and can_stratify
        and ((max_rows and exact_total > max_rows) or (not max_rows and exact_total > 100_000))
    )
    if use_monthly:
        per_month = max(1000, max_rows // 12) if max_rows else None
        rows_fetched = 0
        for mo in range(1, 13):
            y2, m2 = (chosen_year, mo + 1) if mo < 12 else (chosen_year + 1, 1)
            mw = (
                f"{created_col} >= '{chosen_year}-{mo:02d}-01T00:00:00' "
                f"AND {created_col} < '{y2}-{m2:02d}-01T00:00:00'"
            )
            rows_fetched += _socrata_stream_slice(
                client, res_base, mw, order_col, per_month, acc, writer
            )
    else:
        rows_fetched = _socrata_stream_slice(
            client, res_base, where_clause, order_col, max_rows, acc, writer
        )

    cat_col = acc.slots.get("category")
    if exact_total and rows_fetched < exact_total and cat_col:
        _socrata_override_categories(
            client, res_base, cat_col, where_clause, acc
        )

    year = chosen_year or acc.modal_year(fallback_yr)
    return year, exact_total or rows_fetched, None


def _arcgis_where_candidates(col: str, ftype: str, year: int) -> list:
    if ftype == "esriFieldTypeDate":
        return [
            f"{col} >= DATE '{year}-01-01' AND {col} < DATE '{year + 1}-01-01'",
            (
                f"{col} >= timestamp '{year}-01-01 00:00:00' "
                f"AND {col} < timestamp '{year + 1}-01-01 00:00:00'"
            ),
        ]
    if ftype == "esriFieldTypeString":
        return [f"{col} LIKE '{year}%' OR {col} LIKE '%/{year}%'"]
    return []


def _arcgis_probe_year(client, layer_url, created_col, ftype, year_label,
                       target_year: int = None):
    if re.fullmatch(r"20\d{2}", (year_label or "").strip()):
        y_int = int(year_label)
        if target_year and y_int != target_year:
            return y_int, None, 0
        r = client.get(
            f"{layer_url}/query",
            params={"where": "1=1", "returnCountOnly": "true", "f": "json"},
        )
        cnt = r.json().get("count") if r.status_code == 200 else None
        return y_int, "1=1", cnt
    year_order = (target_year,) if target_year else default_target_years()
    if created_col:
        for yr in year_order:
            for wc in _arcgis_where_candidates(created_col, ftype, yr):
                r = client.get(
                    f"{layer_url}/query",
                    params={
                        "where": wc, "returnCountOnly": "true", "f": "json",
                    },
                )
                if r.status_code == 200:
                    data = r.json()
                    cnt = data.get("count")
                    if isinstance(cnt, int) and cnt >= MIN_YEAR_ROWS:
                        return yr, wc, cnt
        if target_year:
            return target_year, None, 0
    r = client.get(
        f"{layer_url}/query",
        params={"where": "1=1", "returnCountOnly": "true", "f": "json"},
    )
    cnt = r.json().get("count") if r.status_code == 200 else None
    return None, "1=1", cnt


def _extract_arcgis(client, table, acc, writer, max_rows,
                    target_year: int = None):
    layer_url = table["table_url"].rstrip("/")
    meta_r = client.get(f"{layer_url}?f=json")
    if meta_r.status_code != 200:
        return None, 0, f"HTTP {meta_r.status_code}"
    meta = meta_r.json()
    if "error" in meta:
        return None, 0, str(meta["error"].get("message", "arcgis error"))

    oid_field = meta.get("objectIdField") or "OBJECTID"
    for f in meta.get("fields", []):
        if f.get("type") == "esriFieldTypeOID":
            oid_field = f["name"]
            break
    date_fields = {
        f["name"] for f in meta.get("fields", [])
        if f.get("type") == "esriFieldTypeDate"
    }
    ftype_map = {f["name"]: f.get("type", "") for f in meta.get("fields", [])}
    created_col = acc.slots.get("created_at")
    need_geom = "latitude" not in acc.slots
    page_size = min(int(meta.get("maxRecordCount") or 1000), 2000)

    chosen_year, where_clause, exact_total = _arcgis_probe_year(
        client, layer_url, created_col,
        ftype_map.get(created_col, ""), table["year_label"],
        target_year=target_year,
    )
    if where_clause is None:
        return chosen_year, 0, f"no rows for {target_year}"

    def _rows_from_features(feats):
        out = []
        for feat in feats:
            attrs = dict(feat.get("attributes") or {})
            for df in date_fields:
                if df in attrs and attrs[df] is not None:
                    attrs[df] = _iso_from_ms(attrs[df])
            if need_geom and feat.get("geometry"):
                geom = feat["geometry"]
                if "y" in geom and "x" in geom:
                    attrs["_geom_lat"] = geom["y"]
                    attrs["_geom_lon"] = geom["x"]
            out.append(attrs)
        return out

    rows_fetched, offset, prev_first_oid = 0, 0, None
    adv = meta.get("advancedQueryCapabilities") or {}
    used_oid_fallback = not adv.get("supportsPagination", True)
    while not used_oid_fallback:
        lim = min(page_size, max_rows - rows_fetched) if max_rows else page_size
        if lim <= 0:
            break
        q = {
            "where": where_clause, "outFields": "*", "outSR": "4326", "f": "json",
            "returnGeometry": "true" if need_geom else "false",
            "resultOffset": str(offset), "resultRecordCount": str(lim),
            "orderByFields": f"{oid_field} ASC",
        }
        r = _get_with_retry(client, f"{layer_url}/query", params=q)
        if r is None or r.status_code != 200:
            if rows_fetched > 0:
                break
            code = r.status_code if r is not None else "network_error"
            return chosen_year, exact_total or 0, f"HTTP {code}"
        data = r.json()
        if "error" in data and offset == 0:
            used_oid_fallback = True
            break
        feats = data.get("features") or []
        if not feats:
            break
        first_oid = (feats[0].get("attributes") or {}).get(oid_field)
        if offset > 0 and first_oid is not None and first_oid == prev_first_oid:
            break
        prev_first_oid = first_oid
        batch = _rows_from_features(feats)
        acc.add_rows(batch)
        writer.write_rows(batch)
        rows_fetched += len(batch)
        offset += len(batch)
        if not data.get("exceededTransferLimit") and len(feats) < lim:
            break

    if used_oid_fallback:
        id_r = client.get(
            f"{layer_url}/query",
            params={"where": where_clause, "returnIdsOnly": "true", "f": "json"},
        )
        oids = (id_r.json().get("objectIds") or []) if id_r.status_code == 200 else []
        if max_rows:
            oids = oids[:max_rows]
        for i in range(0, len(oids), 400):
            slice_ids = ",".join(str(x) for x in oids[i:i + 400])
            r = client.post(
                f"{layer_url}/query",
                data={
                    "objectIds": slice_ids,
                    "outFields": "*",
                    "returnGeometry": "true" if need_geom else "false",
                    "outSR": "4326",
                    "f": "json",
                },
            )
            if r.status_code != 200:
                continue
            feats = r.json().get("features") or []
            if feats:
                batch = _rows_from_features(feats)
                acc.add_rows(batch)
                writer.write_rows(batch)
                rows_fetched += len(batch)

    fallback_yr = target_year or default_target_years()[0]
    year = chosen_year or acc.modal_year(fallback_yr)
    return year, exact_total or rows_fetched, None


def _stream_csv_reader(reader, created_col, target_year, acc, writer, max_rows):
    """Stream 100% of matching CSV rows into metrics; cap only Parquet storage."""
    chunk = []
    pq_written = 0
    total_matching = 0
    seen_years = {}
    for row in reader:
        if target_year is not None and created_col:
            dt = metrics.parse_timestamp(row.get(created_col))
            if dt is not None:
                seen_years[dt.year] = seen_years.get(dt.year, 0) + 1
                if dt.year != target_year:
                    continue
            else:
                continue
        total_matching += 1
        chunk.append(row)
        if len(chunk) >= CHUNK_SIZE:
            acc.add_rows(chunk)
            if not max_rows or pq_written < max_rows:
                take = chunk[:max_rows - pq_written] if max_rows else chunk
                writer.write_rows(take)
                pq_written += len(take)
            chunk = []
    if chunk:
        acc.add_rows(chunk)
        if not max_rows or pq_written < max_rows:
            writer.write_rows(chunk[:max_rows - pq_written] if max_rows else chunk)
    return total_matching, seen_years


def _extract_csv_url(client, url, year_label, acc, writer, max_rows,
                     target_year: int = None, fields=None):
    created_col = acc.slots.get("created_at")
    default_yr = target_year or default_target_years()[0]
    yl = (year_label or "").strip()
    explicit_yr = int(yl) if re.fullmatch(r"20\d{2}", yl) else None
    if target_year and explicit_yr is not None and explicit_yr != target_year:
        return explicit_yr, 0, f"table year {explicit_yr} != {target_year}"
    filter_yr = None if explicit_yr is not None else (default_yr if created_col else None)
    is_pipe_gz = url.lower().endswith(".txt.gz")
    col_names = [f["raw_name"] for f in (fields or [])]

    def _run_once(yr_filter):
        if is_pipe_gz:
            resp = _get_with_retry(client, url)
            if resp.status_code != 200:
                return 0, {}, f"HTTP {resp.status_code}"
            with gzip.GzipFile(fileobj=io.BytesIO(resp.content)) as gz:
                rdr = csv.DictReader(
                    io.TextIOWrapper(gz, encoding="utf-8", errors="replace"),
                    fieldnames=col_names, delimiter="|",
                )
                return (*_stream_csv_reader(rdr, created_col, yr_filter, acc, writer, max_rows), None)
        with client.stream("GET", url) as resp:
            if resp.status_code != 200:
                return 0, {}, f"HTTP {resp.status_code}"
            rdr = csv.DictReader(_csv_lines_no_bom(resp))
            return (*_stream_csv_reader(rdr, created_col, yr_filter, acc, writer, max_rows), None)

    kept, seen, err = _run_once(filter_yr)
    if err:
        return explicit_yr, 0, err
    if target_year and kept < MIN_YEAR_ROWS:
        return target_year, 0, f"no rows for {target_year}"
    if (not target_year) and filter_yr == default_yr and kept < MIN_YEAR_ROWS and seen:
        best_yr = max(seen.keys())
        if best_yr != default_yr:
            kept, _, err = _run_once(best_yr)
            return best_yr, kept, err
    return explicit_yr or filter_yr or acc.modal_year(default_yr), kept, None


def _extract_csv_zip(client, table, acc, writer, max_rows):
    # table_url is "<zip_url>#<member>" from schema_harvest.
    zip_url, _, member = table["table_url"].partition("#")
    yr_lbl = (table["year_label"] or "").strip()
    explicit_yr = int(yr_lbl) if re.fullmatch(r"20\d{2}", yr_lbl) else None
    with tempfile.NamedTemporaryFile(suffix=".zip") as tmp:
        with client.stream("GET", zip_url) as resp:
            if resp.status_code != 200:
                return explicit_yr, 0, f"HTTP {resp.status_code}"
            for blk in resp.iter_bytes(chunk_size=65536):
                tmp.write(blk)
        tmp.flush()
        with zipfile.ZipFile(tmp.name) as zf:
            csv_names = [
                n for n in zf.namelist()
                if n.lower().endswith(".csv") and not n.startswith("__MACOSX")
            ]
            target = member if member in zf.namelist() else sorted(csv_names)[-1]
            with zf.open(target) as raw_f:
                stream = io.TextIOWrapper(
                    raw_f, encoding="utf-8-sig", errors="replace"
                )
                reader = csv.DictReader(stream)
                kept, _ = _stream_csv_reader(
                    reader, acc.slots.get("created_at"),
                    None, acc, writer, max_rows,
                )
    return explicit_yr or acc.modal_year(2025), kept, None


def _extract_ods(client, table, acc, writer, max_rows,
                 target_year: int = None):
    base = table["table_url"].rstrip("/")
    created_col = acc.slots.get("created_at")
    year_order = (target_year,) if target_year else default_target_years()
    fallback_yr = target_year or year_order[0]
    chosen_year = None
    exact_total = None
    where_param = None
    if created_col:
        for yr in year_order:
            wc = f"year({created_col})={yr}"
            r = client.get(
                f"{base}/records",
                params={"select": "count(*) as n", "where": wc, "limit": "1"},
            )
            if r.status_code == 200:
                res = r.json().get("results") or []
                cnt = int(res[0].get("n") or 0) if res else 0
                if cnt >= MIN_YEAR_ROWS:
                    chosen_year = yr
                    exact_total = cnt
                    where_param = wc
                    break
        if target_year and chosen_year is None:
            return target_year, 0, f"no rows for {target_year}"
    exp_params = {"delimiter": ","}
    if where_param:
        exp_params["where"] = where_param
    if max_rows:
        exp_params["limit"] = str(max_rows)
    url = f"{base}/exports/csv?{urllib.parse.urlencode(exp_params)}"
    kept = 0
    with client.stream("GET", url) as resp:
        if resp.status_code != 200:
            return chosen_year, 0, f"HTTP {resp.status_code}"
        reader = csv.DictReader(_csv_lines_no_bom(resp))
        kept, _ = _stream_csv_reader(reader, None, None, acc, writer, max_rows)
    return chosen_year or acc.modal_year(fallback_yr), exact_total or kept, None


def _extract_carto(client, table, acc, writer, max_rows,
                   target_year: int = None):
    parsed = urllib.parse.urlparse(table["table_url"])
    qs = urllib.parse.parse_qs(parsed.query)
    orig_q = (qs.get("q") or [""])[0]
    m = re.search(r"\bFROM\s+([a-zA-Z0-9_.\"]+)", orig_q, re.I)
    if not m:
        return None, 0, "could not parse CARTO table name"
    tbl_name = m.group(1)
    endpoint = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
    created_col = acc.slots.get("created_at")

    year_order = (target_year,) if target_year else default_target_years()
    fallback_yr = target_year or year_order[0]
    chosen_year = None
    where_sql = ""
    exact_total = None
    if created_col:
        for yr in year_order:
            wc = (
                f"WHERE {created_col} >= '{yr}-01-01' "
                f"AND {created_col} < '{yr + 1}-01-01'"
            )
            r = client.get(
                endpoint,
                params={"q": f"SELECT COUNT(*) AS n FROM {tbl_name} {wc}"},
            )
            if r.status_code == 200:
                rows = r.json().get("rows") or []
                cnt = int(rows[0].get("n") or 0) if rows else 0
                if cnt >= MIN_YEAR_ROWS:
                    chosen_year = yr
                    where_sql = wc
                    exact_total = cnt
                    break
        if target_year and chosen_year is None:
            return target_year, 0, f"no rows for {target_year}"
    lim_sql = f" LIMIT {int(max_rows)}" if max_rows else ""
    sql = f"SELECT * FROM {tbl_name} {where_sql} ORDER BY cartodb_id ASC{lim_sql}"
    with client.stream(
        "GET", endpoint, params={"format": "csv", "q": sql}
    ) as resp:
        if resp.status_code != 200:
            return chosen_year, 0, f"HTTP {resp.status_code}"
        reader = csv.DictReader(_csv_lines_no_bom(resp))
        kept, _ = _stream_csv_reader(reader, None, None, acc, writer, max_rows)
    return chosen_year or acc.modal_year(fallback_yr), exact_total or kept, None


def _extract_open311(client, table, acc, writer, max_rows, target_year: int = None):
    """Archive one full calendar year from an Open311 GeoReport v2 endpoint."""
    for yr in (target_year,) if target_year else default_target_years():
        rows = open311.fetch_year(client, table["table_url"], yr, max_rows)
        if len(rows) >= MIN_YEAR_ROWS:
            acc.add_rows(rows)
            writer.write_rows(rows)
            return yr, len(rows), None
    return target_year, 0, f"no rows for {target_year or 'any target year'}"


def _extract_json_generic(client, table, acc, writer, max_rows):
    r = client.get(table["table_url"])
    if r.status_code != 200:
        return None, 0, f"HTTP {r.status_code}"
    data = r.json()
    records = data if isinstance(data, list) else (
        data.get("requests") or data.get("data") or data.get("incidents") or []
    )
    if max_rows:
        records = records[:max_rows]
    if records:
        acc.add_rows(records)
        writer.write_rows(records)
    return acc.modal_year(2025), len(records), None


def process_source(source_row: dict, tables: list, fields_by_table: dict,
                   parquet_dir: Path, population, max_rows: int,
                   write_parquet: bool, target_year: int = None,
                   strict_year: bool = False) -> dict:
    """Extract, archive, and compute normalized metrics for one jurisdiction."""
    sid = source_row["source_id"]
    usable = [t for t in tables if fields_by_table.get(t["table_key"])]
    if not usable:
        return {"source_id": sid, "status": "skipped", "error": "no schema"}

    parts = year_files.tables_for_year(
        sid, target_year or default_target_years()[0], usable)
    tbl = parts[0] if parts else pick_target_table(
        usable, target_year=target_year, strict_year=strict_year)
    if not tbl:
        return {"source_id": sid, "status": "skipped", "year": target_year,
                "error": f"no table for {target_year}"}
    tkey, fields = tbl["table_key"], fields_by_table[tbl["table_key"]]
    if parts:
        target_year = target_year or default_target_years()[0]
    stem = f"{sid}_{target_year or 'latest'}"
    tmp_files, year, exact_total, err = [], None, 0, None
    for idx, part in enumerate(parts or [tbl]):
        tmp_files.append(parquet_dir / f"{stem}_tmp{idx}.parquet")
        acc, year, total, err = _extract_table(
            source_row, part, fields_by_table[part["table_key"]],
            tmp_files[-1] if write_parquet else None, max_rows, target_year)
        exact_total += total or 0
        if parts and not max_rows and (err or acc.total_rows < (total or 0)):
            # A joined year with a part missing would look complete.
            for tmp in tmp_files:
                tmp.unlink(missing_ok=True)
            return {"source_id": sid, "table_key": tkey, "year": target_year, "status": "error",
                    "error": err or f"incomplete: {part['table_key']}", "rows": 0, "exact_total": exact_total}

    year = year or target_year or default_target_years()[0]
    if target_year and year != target_year:
        for tmp in tmp_files:
            tmp.unlink(missing_ok=True)
        return {"source_id": sid, "table_key": tkey, "year": year, "status": "skipped",
                "error": f"extracted year {year} != {target_year}", "rows": 0, "exact_total": exact_total}
    if write_parquet and tmp_files[0].exists():
        joined = [(p, fields_by_table[t["table_key"]])
                  for p, t in zip(tmp_files, parts or [tbl]) if p.exists()]
        if len(joined) > 1 or year_files.holds_other_years(
                year_files.years_in_file(*joined[0]), year):
            one_year = parquet_dir / f"{stem}_one_year.parquet"
            exact_total = year_files.write_year(joined, year, one_year)
            for tmp in tmp_files:
                tmp.unlink(missing_ok=True)
            one_year.replace(tmp_files[0])
            acc = year_files.accumulate(tmp_files[0], fields)
    file_bytes, final_pq = 0, None
    if write_parquet and tmp_files[0].exists():
        if acc.total_rows > 0:
            final_pq = parquet_dir / f"{sid}_{year}.parquet"
            tmp_files[0].replace(final_pq)
            file_bytes = final_pq.stat().st_size
        else:
            tmp_files[0].unlink(missing_ok=True)
    if acc.total_rows == 0:
        return {"source_id": sid, "table_key": tkey, "year": year,
                "status": "skipped" if strict_year else "error",
                "error": err or "0 rows extracted", "rows": 0, "exact_total": exact_total}

    geo_key = (source_row["place_geoid"]
               or (f"county:{source_row['county_fips']}" if source_row.get("county_fips") else sid))
    metric_rows, cat_rows, prof_rows = acc.finalize(
        place_geoid=geo_key, source_url=source_row["dataset_url"], population=population,
        exact_total_rows=exact_total if exact_total >= acc.total_rows else None,
    )
    return {
        "source_id": sid, "table_key": tkey, "year": year, "status": "ok", "error": err,
        "rows": acc.total_rows, "exact_total": max(exact_total or 0, acc.total_rows),
        "parquet_path": str(final_pq) if final_pq else None, "file_bytes": file_bytes,
        "is_complete_year": year_files.is_whole_year(acc, db.now_iso()),
        "metrics": metric_rows, "categories": cat_rows, "profiles": prof_rows,
    }


def _extract_table(source_row, tbl, fields, out_path, max_rows, target_year):
    """Read one table into `out_path`; returns (accumulator, year, total, error)."""
    acc = metrics.MetricsAccumulator(fields)
    writer = (
        metrics.ParquetStreamWriter(out_path, [f["raw_name"] for f in fields])
        if out_path else _NullWriter()
    )
    fmt = (tbl["format"] or source_row["access_method"] or "").lower()
    year, total, err = None, 0, None
    try:
        with httpx.Client(timeout=TIMEOUT, headers=HEADERS, follow_redirects=True) as client:
            if fmt == "socrata":
                year, total, err = _extract_socrata(
                    client, tbl, fields, acc, writer, max_rows, target_year=target_year)
            elif fmt == "arcgis":
                year, total, err = _extract_arcgis(
                    client, tbl, acc, writer, max_rows, target_year=target_year)
            elif fmt in ("csv", "ckan", "ckan_csv", "pipe_gz"):
                year, total, err = _extract_csv_url(
                    client, tbl["table_url"], tbl["year_label"], acc, writer,
                    max_rows, target_year=target_year, fields=fields)
            elif fmt == "csv_zip":
                year, total, err = _extract_csv_zip(client, tbl, acc, writer, max_rows)
            elif fmt in ("ods", "opendatasoft"):
                year, total, err = _extract_ods(
                    client, tbl, acc, writer, max_rows, target_year=target_year)
            elif fmt == "carto":
                year, total, err = _extract_carto(
                    client, tbl, acc, writer, max_rows, target_year=target_year)
            elif fmt == "open311":
                year, total, err = _extract_open311(
                    client, tbl, acc, writer, max_rows, target_year=target_year)
            elif fmt == "json":
                year, total, err = _extract_json_generic(client, tbl, acc, writer, max_rows)
            else:
                err = f"unsupported format: {fmt}"
    except Exception as exc:  # pylint: disable=broad-exception-caught
        err = f"{type(exc).__name__}: {str(exc)[:140]}"
    writer.close()
    return acc, year, total, err


class _NullWriter:
    def write_rows(self, _rows):
        return None

    def close(self) -> int:
        return 0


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
        tables_by_src.setdefault(r["source_id"], []).append(dict(r))
    for r in conn.execute("SELECT * FROM schema_fields_311 ORDER BY field_index"):
        fields_by_src.setdefault(r["source_id"], {}).setdefault(
            r["table_key"], []
        ).append(dict(r))

    ok_n = err_n = skipped_n = total_rows = total_bytes = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {
            pool.submit(
                process_source, s, tables_by_src.get(s["source_id"], []),
                fields_by_src.get(s["source_id"], {}), pq_dir,
                pops.get(s.get("place_geoid")), max_rows, write_parquet,
                target_year, strict_year,
            ): s
            for s in sources
        }
        for fut in concurrent.futures.as_completed(futs):
            src = futs[fut]
            res = fut.result()
            sid = res["source_id"]
            if res["status"] == "ok":
                if preserve_frozen and is_archive_frozen(conn, sid, res["year"]):
                    frozen_skipped += 1
                    continue
                ok_n += 1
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
                    "notes": res.get("error"),
                })
                conn.commit()
                logger.info(
                    "OK %-16s %-22s yr=%s rows=%d/%d pq=%.2fMB metrics=%d",
                    sid, src["jurisdiction"][:22], res["year"], res["rows"],
                    res["exact_total"], (res["file_bytes"] or 0) / 1e6, len(res["metrics"]),
                )
            elif res["status"] == "skipped" and strict_year:
                skipped_n += 1
            else:
                err_n += 1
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
        "processed_ok": ok_n, "processed_err": err_n,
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
