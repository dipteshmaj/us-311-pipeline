"""
Read the rows of one 311 table, for each kind of data portal.

Every reader streams rows into a metrics accumulator and a Parquet writer,
asks the portal how many rows to expect, and can be limited to the requests
created in one calendar year. Contact columns are never requested from portals
that let us choose columns.
"""

import csv
import datetime
import gzip
import io
import re
import tempfile
import time
import urllib.parse
import zipfile

import httpx

from . import canonical, metrics, open311

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
}
TIMEOUT = httpx.Timeout(120.0, connect=20.0)
MIN_YEAR_ROWS = 25
CHUNK_SIZE = 10_000
LARGE_PAGE = 5_000
# Read a whole table when its server cannot filter by date, up to this size.
WHOLE_TABLE_ROWS = 300_000
NO_ROWS = "no rows for"
NO_ANSWER = "no answer to a row count"
RETRY_WAITS = (2, 15)
# ArcGIS servers answer HTTP 404 to a longer address; they take the same query as a form.
LONGEST_QUERY = 1900


def default_target_years(ref_year: int = None) -> tuple:
    """Dynamic year probe order: latest complete calendar year first, then current."""
    cy = ref_year or datetime.datetime.now(datetime.timezone.utc).year
    prev = cy - 1
    return (prev, prev - 1, prev - 2, prev - 3, cy)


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
    return f"{col} LIKE '%{year}%'"


def _csv_lines(resp):
    """
    Text lines of a CSV download, ended by "\\n", "\\r\\n" or "\\r". A few cities
    still write Windows-1252.
    """
    first, rest = True, b""
    for chunk in resp.iter_bytes():
        lines = (rest + chunk).splitlines(keepends=True)
        # The next chunk may continue the last line, or finish its "\\r\\n".
        rest = lines.pop() if lines and not lines[-1].endswith(b"\n") else b""
        for line in lines:
            yield _csv_text(line, first)
            first = False
    if rest:
        yield _csv_text(rest, first)


def _csv_text(line: bytes, first: bool) -> str:
    line = line.rstrip(b"\r\n")
    try:
        return line.decode("utf-8-sig" if first else "utf-8")
    except UnicodeDecodeError:
        return line.decode("cp1252", errors="replace")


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


def _is_busy(resp) -> bool:
    """True for an answer that may be different on the next try."""
    return resp.status_code in (408, 429) or resp.status_code >= 500


def _get_with_retry(client, url: str, params: dict = None):
    """GET with up to 3 attempts while the network or the server is busy."""
    last = None
    as_form = url.endswith("/query") and (
        len(urllib.parse.urlencode(params or {})) > LONGEST_QUERY)
    for wait in (*RETRY_WAITS, None):
        try:
            last = client.post(url, data=params) if as_form else client.get(url, params=params)
            if not _is_busy(last):
                break
        except httpx.HTTPError:
            last = None
        if wait:
            time.sleep(wait)
    return last


def _nothing_found(year, answered: bool) -> str:
    return f"{NO_ROWS} {year}" if answered else NO_ANSWER


def _socrata_count(client, res_base, where_clause=None):
    """Rows matching a filter, or None when the portal does not answer."""
    params = {"$select": "count(*)"}
    if where_clause:
        params["$where"] = where_clause
    r = _get_with_retry(client, f"{res_base}.json", params=params)
    if r is None or r.status_code != 200 or not r.json():
        return None
    return int(list(r.json()[0].values())[0])


def _socrata_stream_slice(client, res_base, where_clause, order_col, limit_n,
                          acc, writer, columns=()) -> int:
    page_size, offset, fetched = 50_000, 0, 0
    while limit_n is None or fetched < limit_n:
        lim = page_size if limit_n is None else min(page_size, limit_n - fetched)
        params = {"$limit": str(lim), "$offset": str(offset), "$order": order_col}
        if columns:
            params["$select"] = ",".join(columns)
        if where_clause:
            params["$where"] = where_clause
        page_n, problem = 0, None
        for wait in (*RETRY_WAITS, None):
            try:
                with client.stream("GET", f"{res_base}.csv", params=params) as resp:
                    if resp.status_code != 200:
                        problem = f"HTTP {resp.status_code}"
                        if _is_busy(resp) and wait:
                            time.sleep(wait)
                            continue
                        break
                    chunk = []
                    for row in csv.DictReader(_csv_lines(resp)):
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
                    problem = None
                    break
            except httpx.HTTPError as exc:
                problem = type(exc).__name__
                if page_n == 0 and wait:
                    time.sleep(wait)
                    continue
                break
        if problem:
            raise httpx.HTTPError(f"{problem} after {fetched} rows")
        if page_n < lim:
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
    columns = metrics.columns_to_request(list(ftype_map))

    year_order = (target_year,) if target_year else default_target_years()
    fallback_yr = target_year or year_order[0]
    chosen_year = None
    where_clause = None
    exact_total = None
    yr_lbl = (table["year_label"] or "").strip()
    labeled = int(yr_lbl) if re.fullmatch(r"20\d{2}", yr_lbl) else None
    if labeled and target_year and labeled != target_year:
        return labeled, 0, f"table year {labeled} != {target_year}"
    if created_col:
        answered = False
        for yr in (labeled,) if labeled else year_order:
            wc = _socrata_where_for_year(
                created_col, ftype_map.get(created_col, ""), yr
            )
            cnt = _socrata_count(client, res_base, wc)
            answered = answered or cnt is not None
            if cnt is not None and cnt >= MIN_YEAR_ROWS:
                chosen_year = yr
                where_clause = wc
                exact_total = cnt
                break
        if target_year and chosen_year is None and not labeled:
            return target_year, 0, _nothing_found(target_year, answered)
    if labeled and chosen_year is None:
        chosen_year = labeled
        exact_total = _socrata_count(client, res_base)
        if target_year and exact_total is None:
            return target_year, 0, NO_ANSWER

    order_col = f"{created_col} ASC, :id" if created_col else ":id"
    is_dt = (ftype_map.get(created_col, "")).lower() in (
        "calendar_date", "floating_timestamp", "date", "timestamp",
    )
    can_stratify = bool(chosen_year and created_col and is_dt)
    # Far pages of one large query time out, so a long year is read by month.
    if exact_total and exact_total > 100_000 and can_stratify and not max_rows:
        rows_fetched = 0
        for mo in range(1, 13):
            y2, m2 = (chosen_year, mo + 1) if mo < 12 else (chosen_year + 1, 1)
            mw = (
                f"{created_col} >= '{chosen_year}-{mo:02d}-01T00:00:00' "
                f"AND {created_col} < '{y2}-{m2:02d}-01T00:00:00'"
            )
            rows_fetched += _socrata_stream_slice(
                client, res_base, mw, order_col, None, acc, writer, columns
            )
    else:
        rows_fetched = _socrata_stream_slice(
            client, res_base, where_clause, order_col, max_rows, acc, writer,
            columns,
        )

    cat_col = acc.slots.get("category")
    if exact_total and rows_fetched < exact_total and cat_col and not max_rows:
        _socrata_override_categories(
            client, res_base, cat_col, where_clause, acc
        )

    year = chosen_year or acc.modal_year(fallback_yr)
    return year, exact_total or rows_fetched, None


def _arcgis_where_candidates(col: str, ftype: str, year: int) -> list:
    if ftype in ("esriFieldTypeDate", "esriFieldTypeDateOnly",
                 "esriFieldTypeTimestampOffset"):
        return [
            f"{col} >= DATE '{year}-01-01' AND {col} < DATE '{year + 1}-01-01'",
            (
                f"{col} >= timestamp '{year}-01-01 00:00:00' "
                f"AND {col} < timestamp '{year + 1}-01-01 00:00:00'"
            ),
        ]
    if ftype == "esriFieldTypeString":
        return [f"{col} LIKE '%{year}%'"]
    return []


def _arcgis_count(client, layer_url, where: str):
    """Rows matching a filter, or None when the server does not answer."""
    for wait in (0, 5, 20):
        time.sleep(wait)
        r = _get_with_retry(client, f"{layer_url}/query", params={
            "where": where, "returnCountOnly": "true", "f": "json"})
        try:
            data = r.json() if r is not None and r.status_code == 200 else {}
        except ValueError:
            data = {}
        # A busy server reports its error with status 200; a refused filter
        # (code 400) will not work on a second try.
        if "count" in data or (data.get("error") or {}).get("code", 400) < 500:
            break
    return data.get("count") if isinstance(data.get("count"), int) else None


def _arcgis_probe_year(client, table, created_col, ftype,
                       target_year: int = None):
    """(year, filter, row count, error) for the best year a layer can give."""
    layer_url = table["table_url"].rstrip("/")
    only = table.get("row_filter")

    def _where(clause):
        return f"({clause}) AND ({only})" if only else clause

    if re.fullmatch(r"20\d{2}", (table["year_label"] or "").strip()):
        y_int, total, err = int(table["year_label"]), None, None
        if target_year and y_int != target_year:
            err = f"table year {y_int} != {target_year}"
        else:
            total = _arcgis_count(client, layer_url, _where("1=1"))
            if target_year and total is None:
                err = NO_ANSWER
        return y_int, None if err else _where("1=1"), total, err
    year_order = (target_year,) if target_year else default_target_years()
    answered = False
    for yr in year_order if created_col else ():
        for wc in _arcgis_where_candidates(created_col, ftype, yr):
            cnt = _arcgis_count(client, layer_url, _where(wc))
            answered = answered or cnt is not None
            if cnt is not None and cnt >= MIN_YEAR_ROWS:
                return yr, _where(wc), cnt, None
    if target_year and answered:
        return target_year, None, 0, f"{NO_ROWS} {target_year}"
    total = _arcgis_count(client, layer_url, _where("1=1"))
    if target_year and (total is None or total > WHOLE_TABLE_ROWS):
        return target_year, None, 0, "the server cannot filter by date"
    return None, _where("1=1"), total, None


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
    adv = meta.get("advancedQueryCapabilities") or {}
    # Many servers send up to five of their usual pages at once, in about the
    # same time. Slow ones need that.
    factor = min(5, -(-LARGE_PAGE // page_size)) if (
        adv.get("supportsMaxRecordCountFactor")) else 1

    chosen_year, where_clause, exact_total, err = _arcgis_probe_year(
        client, table, created_col, ftype_map.get(created_col, ""),
        target_year=target_year,
    )
    if where_clause is None:
        return chosen_year, 0, err
    out_fields = ",".join(metrics.columns_to_request(list(ftype_map))) or "*"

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
    used_oid_fallback = not adv.get("supportsPagination", True)
    while not used_oid_fallback:
        lim = min(page_size * factor, LARGE_PAGE) if factor > 1 else page_size
        if max_rows:
            lim = min(lim, max_rows - rows_fetched)
        if lim <= 0:
            break
        q = {
            "where": where_clause, "outFields": out_fields, "outSR": "4326", "f": "json",
            "returnGeometry": "true" if need_geom else "false",
            "resultOffset": str(offset), "resultRecordCount": str(lim),
            "orderByFields": f"{oid_field} ASC",
            **({"maxRecordCountFactor": str(factor)} if factor > 1 else {}),
        }
        r = _get_with_retry(client, f"{layer_url}/query", params=q)
        if factor > 1 and (r is None or r.status_code != 200 or "error" in r.json()):
            factor = 1  # ask for the same requests in usual pages
            continue
        if r is None or r.status_code != 200:
            if rows_fetched > 0:
                break
            code = r.status_code if r is not None else "network_error"
            return chosen_year, exact_total or 0, f"HTTP {code}"
        data = r.json()
        for wait in (5, 20) if "error" in data and offset else ():
            time.sleep(wait)
            r = _get_with_retry(client, f"{layer_url}/query", params=q)
            data = r.json() if r is not None and r.status_code == 200 else data
            if "error" not in data:
                break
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
        if not data.get("exceededTransferLimit") and len(feats) < min(lim, page_size):
            break

    if used_oid_fallback:
        id_r = client.get(
            f"{layer_url}/query",
            params={"where": where_clause, "returnIdsOnly": "true", "f": "json"},
        )
        oids = (id_r.json().get("objectIds") or []) if id_r.status_code == 200 else []
        if max_rows:
            oids = oids[:max_rows]
        elif oids:
            exact_total = len(oids)  # some of these servers count every year
        for i in range(0, len(oids), 400):
            slice_ids = ",".join(str(x) for x in oids[i:i + 400])
            r = client.post(
                f"{layer_url}/query",
                data={
                    "objectIds": slice_ids,
                    "outFields": out_fields,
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
    """Stream the rows of one year, or of a whole file, up to `max_rows`."""
    chunk = []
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
            writer.write_rows(chunk)
            chunk = []
        if total_matching == max_rows:
            break
    if chunk:
        acc.add_rows(chunk)
        writer.write_rows(chunk)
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
            rdr = csv.DictReader(_csv_lines(resp))
            return (*_stream_csv_reader(rdr, created_col, yr_filter, acc, writer, max_rows), None)

    kept, seen, err = _run_once(filter_yr)
    if err:
        return explicit_yr, 0, err
    if target_year and kept < MIN_YEAR_ROWS:
        return target_year, 0, f"{NO_ROWS} {target_year}"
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
        answered = False
        for yr in year_order:
            wc = f"year({created_col})={yr}"
            r = _get_with_retry(
                client, f"{base}/records",
                params={"select": "count(*) as n", "where": wc, "limit": "1"},
            )
            if r is not None and r.status_code == 200:
                answered = True
                res = r.json().get("results") or []
                cnt = int(res[0].get("n") or 0) if res else 0
                if cnt >= MIN_YEAR_ROWS:
                    chosen_year = yr
                    exact_total = cnt
                    where_param = wc
                    break
        if target_year and chosen_year is None:
            return target_year, 0, _nothing_found(target_year, answered)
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
        reader = csv.DictReader(_csv_lines(resp))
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
        answered = False
        for yr in year_order:
            wc = (
                f"WHERE {created_col} >= '{yr}-01-01' "
                f"AND {created_col} < '{yr + 1}-01-01'"
            )
            r = _get_with_retry(
                client, endpoint,
                params={"q": f"SELECT COUNT(*) AS n FROM {tbl_name} {wc}"},
            )
            if r is not None and r.status_code == 200:
                answered = True
                rows = r.json().get("rows") or []
                cnt = int(rows[0].get("n") or 0) if rows else 0
                if cnt >= MIN_YEAR_ROWS:
                    chosen_year = yr
                    where_sql = wc
                    exact_total = cnt
                    break
        if target_year and chosen_year is None:
            return target_year, 0, _nothing_found(target_year, answered)
    lim_sql = f" LIMIT {int(max_rows)}" if max_rows else ""
    sql = f"SELECT * FROM {tbl_name} {where_sql} ORDER BY cartodb_id ASC{lim_sql}"
    with client.stream(
        "GET", endpoint, params={"format": "csv", "q": sql}
    ) as resp:
        if resp.status_code != 200:
            return chosen_year, 0, f"HTTP {resp.status_code}"
        reader = csv.DictReader(_csv_lines(resp))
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
    return target_year, 0, f"{NO_ROWS} {target_year or 'any target year'}"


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


def read_table(source_row, tbl, fields, out_path, max_rows, target_year):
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
