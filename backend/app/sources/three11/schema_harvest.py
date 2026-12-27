"""
Exhaustive schema harvester for US 311 open datasets.

Iterates over every jurisdiction and per-year table in `catalog_sources.json`,
inspects every raw column, type, fill rate, row count and sample values via
the portal's native API or bounded CSV streaming, maps raw columns via
`canonical.normalize_field_name`, and writes results into `us_311.db`.

Usage:
    cd backend
    python -m app.sources.three11.schema_harvest
    python -m app.sources.three11.schema_harvest --source city_3651000
"""

import argparse
import concurrent.futures
import csv
import gzip
import io
import json
import logging
import re
import zipfile
from pathlib import Path

import httpx

from . import canonical, db, metrics, normalize, year_files

logger = logging.getLogger(__name__)
CATALOG_PATH = Path(__file__).resolve().parent / "catalog_sources.json"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
}
TIMEOUT = httpx.Timeout(15.0, connect=10.0)
SAMPLE_ROWS = 25
CSV_PEEK_BYTES = 131_072  # 128 KB bounded peek for streaming CSV headers


def load_catalog() -> list:
    with open(CATALOG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def _infer_type(values: list) -> str:
    non_empty = [str(v).strip() for v in values
                 if v is not None and str(v).strip() != ""]
    if not non_empty:
        return "unknown"
    if all(re.match(r"^-?\d+$", v) for v in non_empty):
        return "integer"
    if all(re.match(r"^-?\d+(\.\d+)?$", v) for v in non_empty):
        return "float"
    if all(re.match(r"^\d{4}-\d{2}-\d{2}", v) or
           re.match(r"^\d{1,2}/\d{1,2}/\d{2,4}", v) for v in non_empty):
        return "datetime"
    return "text"


def _summarize_records(names: list, records: list, types=None,
                       descriptions=None) -> list:
    """Build field dicts (fill rate, distinct count, samples) from rows."""
    types = types or {}
    descriptions = descriptions or {}
    n = len(records)
    fields = []
    for name in names:
        vals = [r.get(name) for r in records]
        present = [v for v in vals if v is not None and str(v).strip() != ""]
        uniq = list(dict.fromkeys(str(v)[:120] for v in present))
        canon, _, _ = canonical.normalize_field_name(name)
        fields.append({
            "raw_name": name,
            "raw_type": types.get(name) or _infer_type(present),
            "description": descriptions.get(name),
            "canonical_field": canon,
            "non_null_rate": round(len(present) / n, 3) if n else None,
            "distinct_count": len(uniq) if n else None,
            "sample_values": uniq[:3],
        })
    return fields


def _harvest_socrata(client: httpx.Client, tbl: dict) -> list:
    r = client.get(tbl["url"])
    if r.status_code != 200:
        return [({
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": tbl["url"],
            "format": "socrata", "http_status": str(r.status_code),
        }, [])]
    meta = r.json()
    cols = [c for c in meta.get("columns", [])
            if not (c.get("fieldName") or "").startswith(":@")]
    row_count = None
    fields = []
    for c in cols:
        raw_name = c.get("fieldName") or c.get("name") or ""
        cached = c.get("cachedContents") or {}
        non_null = cached.get("non_null")
        nulls = cached.get("null")
        nn = int(non_null) if str(non_null).isdigit() else None
        nu = int(nulls) if str(nulls).isdigit() else None
        tot = (nn + nu) if (nn is not None and nu is not None) else None
        if tot is not None and (row_count is None or tot > row_count):
            row_count = tot
        top = cached.get("top") or []
        samples = [str(t.get("item"))[:120] for t in top[:3]
                   if isinstance(t, dict) and t.get("item") is not None]
        card = cached.get("cardinality")
        canon, _, _ = canonical.normalize_field_name(raw_name)
        fields.append({
            "raw_name": raw_name,
            "raw_type": c.get("dataTypeName") or c.get("renderTypeName"),
            "description": c.get("description") or c.get("name"),
            "canonical_field": canon,
            "non_null_rate": round(nn / tot, 3) if tot else None,
            "distinct_count": int(card) if str(card).isdigit() else None,
            "sample_values": samples,
        })
    mod = meta.get("rowsUpdatedAt")
    return [(
        {
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": meta.get("name") or tbl["name"],
            "table_url": tbl["url"], "format": "socrata",
            "row_count": row_count, "field_count": len(fields),
            "last_modified": str(mod) if mod else None,
            "http_status": "200", "notes": None,
        },
        fields,
    )]


def _arcgis_layer_url(client: httpx.Client, url: str) -> str:
    clean = url.strip().rstrip("/")
    if re.search(r"/(FeatureServer|MapServer)/\d+$", clean):
        return clean
    if clean.endswith("/FeatureServer") or clean.endswith("/MapServer"):
        r = client.get(f"{clean}?f=json")
        if r.status_code == 200:
            data = r.json()
            layers = data.get("layers") or data.get("tables") or []
            if layers:
                return f"{clean}/{layers[0]['id']}"
        return f"{clean}/0"
    return clean


def _harvest_arcgis(client: httpx.Client, tbl: dict) -> list:
    layer_url = _arcgis_layer_url(client, tbl["url"])
    r = client.get(f"{layer_url}?f=json")
    if r.status_code != 200:
        return [({
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": layer_url,
            "format": "arcgis", "http_status": str(r.status_code),
        }, [])]
    meta = r.json()
    if "error" in meta:
        return [({
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": layer_url,
            "format": "arcgis",
            "http_status": f"err:{meta['error'].get('code')}",
            "notes": str(meta["error"].get("message"))[:160],
        }, [])]
    raw_fields = meta.get("fields") or []
    names = [f["name"] for f in raw_fields]
    types = {f["name"]: f.get("type") for f in raw_fields}
    descs = {f["name"]: f.get("alias") for f in raw_fields}

    row_count = None
    try:
        rc = client.get(
            f"{layer_url}/query",
            params={"where": "1=1", "returnCountOnly": "true", "f": "json"},
        )
        if rc.status_code == 200:
            row_count = rc.json().get("count")
    except httpx.HTTPError:
        pass

    records = []
    try:
        rs = client.get(
            f"{layer_url}/query",
            params={"where": "1=1",
                    "outFields": ",".join(metrics.columns_to_request(names)) or "*",
                    "resultRecordCount": str(SAMPLE_ROWS), "f": "json"},
        )
        if rs.status_code == 200:
            records = [f.get("attributes") or {}
                       for f in rs.json().get("features") or []]
    except httpx.HTTPError:
        pass

    fields = _summarize_records(names, records, types=types,
                                descriptions=descs)
    edit_ms = (meta.get("editingInfo") or {}).get("lastEditDate")
    return [(
        {
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": meta.get("name") or tbl["name"],
            "table_url": layer_url, "format": "arcgis",
            "row_count": row_count, "field_count": len(fields),
            "last_modified": str(edit_ms) if edit_ms else None,
            "http_status": "200", "notes": None,
        },
        fields,
    )]


def _peek_csv(client: httpx.Client, url: str) -> tuple:
    """Stream up to CSV_PEEK_BYTES of a CSV URL -> (http_status, fields)."""
    buf = bytearray()
    with client.stream("GET", url,
                       headers={"Range": f"bytes=0-{CSV_PEEK_BYTES - 1}"},
                       follow_redirects=True) as r:
        if r.status_code not in (200, 206):
            return str(r.status_code), []
        for chunk in r.iter_bytes():
            buf.extend(chunk)
            if len(buf) >= CSV_PEEK_BYTES:
                break
    text = buf.decode("utf-8-sig", errors="replace")
    lines = text.splitlines()
    if len(lines) > 2:
        lines = lines[:-1]  # drop possibly truncated last line
    reader = csv.DictReader(io.StringIO("\n".join(lines)))
    if not reader.fieldnames:
        return "200", []
    names = [n for n in reader.fieldnames if n]
    records = []
    for row in reader:
        records.append(row)
        if len(records) >= SAMPLE_ROWS:
            break
    return "200", _summarize_records(names, records)


def _ckan_files(client: httpx.Client, tbl: dict) -> list:
    """The CSV files of one CKAN package as table records, columns not read."""
    r = client.get(tbl["url"])
    if r.status_code != 200:
        return []
    out = []
    for res in (r.json().get("result") or {}).get("resources") or []:
        fmt = (res.get("format") or "").upper()
        url = res.get("url") or ""
        name = res.get("name") or res.get("description") or res.get("id", "")
        if fmt != "CSV" and not url.lower().endswith(".csv"):
            continue
        # The file name, not the whole address: IDs can hold "2026" by chance.
        yr_m = re.search(r"(20\d\d)", f"{name} {url.rsplit('/', 1)[-1]}")
        yr = yr_m.group(1) if yr_m else tbl["year"]
        out.append({
            "table_key": f"{tbl['key']}_{yr}_{res.get('id', '')[:6]}",
            "year_label": yr, "table_name": name[:160], "table_url": url,
            "format": "ckan_csv", "row_count": None,
            "last_modified": str(res.get("last_modified") or "")[:19] or None,
        })
    return out


def _harvest_ckan(client: httpx.Client, tbl: dict) -> list:
    out = []
    for meta in _ckan_files(client, tbl):
        try:
            status, fields = _peek_csv(client, meta["table_url"])
        except httpx.HTTPError as e:
            status, fields = f"err:{type(e).__name__}", []
        out.append(({**meta, "field_count": len(fields),
                     "http_status": status, "notes": None}, fields))
    return out or [({
        "table_key": tbl["key"], "year_label": tbl["year"],
        "table_name": tbl["name"], "table_url": tbl["url"],
        "format": "ckan", "http_status": "err:no CSV files",
    }, [])]


def _harvest_ods(client: httpx.Client, tbl: dict) -> list:
    r = client.get(tbl["url"])
    if r.status_code != 200:
        return [({
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": tbl["url"],
            "format": "opendatasoft", "http_status": str(r.status_code),
        }, [])]
    meta = r.json()
    raw_fields = meta.get("fields") or []
    names = [f["name"] for f in raw_fields]
    types = {f["name"]: f.get("type") for f in raw_fields}
    descs = {f["name"]: f.get("label") for f in raw_fields}
    rc = (meta.get("metas") or {}).get("default", {}).get("records_count")
    records = []
    try:
        rs = client.get(f"{tbl['url']}/records",
                        params={"limit": str(SAMPLE_ROWS)})
        if rs.status_code == 200:
            records = rs.json().get("results") or []
    except httpx.HTTPError:
        pass
    fields = _summarize_records(names, records, types=types,
                                descriptions=descs)
    return [(
        {
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": tbl["url"],
            "format": "opendatasoft", "row_count": rc,
            "field_count": len(fields), "http_status": "200",
        },
        fields,
    )]


def _harvest_generic_json(client: httpx.Client, tbl: dict) -> list:
    r = client.get(tbl["url"], follow_redirects=True)
    if r.status_code != 200:
        return [({
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": tbl["url"],
            "format": tbl["kind"], "http_status": str(r.status_code),
        }, [])]
    data = r.json()
    if isinstance(data, dict):
        records = (data.get("rows") or data.get("issues")
                   or data.get("incidents") or data.get("results")
                   or data.get("data") or [])
    elif isinstance(data, list):
        records = data
    else:
        records = []
    records = [rec for rec in records[:SAMPLE_ROWS] if isinstance(rec, dict)]
    names = list(dict.fromkeys(k for rec in records for k in rec.keys()))
    fields = _summarize_records(names, records)
    return [(
        {
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": tbl["url"],
            "format": tbl["kind"], "row_count": None,
            "field_count": len(fields), "http_status": "200",
        },
        fields,
    )]


def _harvest_csv_zip(client: httpx.Client, tbl: dict) -> list:
    """
    Download a ZIP of annual CSVs (e.g. St. Louis csb.zip) and peek each, or
    only the one named after "#" in the address.
    """
    address, _, only = tbl["url"].partition("#")
    r = client.get(address, follow_redirects=True, timeout=60.0)
    if r.status_code != 200:
        return [({
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": tbl["url"],
            "format": "csv_zip", "http_status": str(r.status_code),
        }, [])]
    out = []
    with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
        for member in sorted(n for n in zf.namelist()
                             if n.lower().endswith(".csv") and only in ("", n)):
            yr_m = re.search(r"(20\d\d)", member)
            yr = yr_m.group(1) if yr_m else tbl["year"]
            with zf.open(member) as raw:
                text = raw.read(CSV_PEEK_BYTES).decode(
                    "utf-8-sig", errors="replace")
            lines = text.splitlines()
            if len(lines) > 2:
                lines = lines[:-1]
            reader = csv.DictReader(io.StringIO("\n".join(lines)))
            names = [n for n in (reader.fieldnames or []) if n]
            recs = []
            for row in reader:
                recs.append(row)
                if len(recs) >= SAMPLE_ROWS:
                    break
            fields = _summarize_records(names, recs)
            out.append((
                {
                    "table_key": tbl["key"] if only else
                    f"{tbl['key']}_{Path(member).stem}",
                    "year_label": yr, "table_name": Path(member).name,
                    "table_url": f"{address}#{member}", "format": "csv_zip",
                    "field_count": len(fields), "http_status": "200",
                },
                fields,
            ))
    return out


def _harvest_single_csv(client: httpx.Client, tbl: dict) -> list:
    status, fields = _peek_csv(client, tbl["url"])
    return [(
        {"table_key": tbl["key"], "year_label": tbl["year"],
         "table_name": tbl["name"], "table_url": tbl["url"],
         "format": "csv", "field_count": len(fields),
         "http_status": status},
        fields,
    )]


def _harvest_pipe_gz(client: httpx.Client, tbl: dict) -> list:
    """Inspect a gzipped pipe-delimited file (optional explicit columns)."""
    resp = client.get(tbl["url"])
    if resp.status_code != 200:
        return [(
            {"table_key": tbl["key"], "year_label": tbl["year"],
             "table_name": tbl["name"], "table_url": tbl["url"],
             "format": "pipe_gz", "field_count": 0,
             "http_status": str(resp.status_code)},
            [],
        )]
    cols = tbl.get("columns") or []
    records = []
    with gzip.GzipFile(fileobj=io.BytesIO(resp.content)) as gz:
        text = io.TextIOWrapper(gz, encoding="utf-8", errors="replace")
        reader = csv.reader(text, delimiter="|")
        if not cols:
            cols = next(reader, [])
        for row in reader:
            if len(records) >= 500:
                break
            records.append(dict(zip(cols, row)))
    fields = _summarize_records(cols, records)
    return [(
        {"table_key": tbl["key"], "year_label": tbl["year"],
         "table_name": tbl["name"], "table_url": tbl["url"],
         "format": "pipe_gz", "field_count": len(fields),
         "http_status": "200"},
        fields,
    )]


HARVESTERS = {
    "socrata": _harvest_socrata,
    "arcgis": _harvest_arcgis,
    "ckan": _harvest_ckan,
    "ods": _harvest_ods,
    "csv": _harvest_single_csv,
    "ckan_csv": _harvest_single_csv,
    "opendatasoft": _harvest_ods,
    "csv_zip": _harvest_csv_zip,
    "pipe_gz": _harvest_pipe_gz,
    "carto": _harvest_generic_json,
    "open311": _harvest_generic_json,
    "json": _harvest_generic_json,
}


def harvest_table(client: httpx.Client, tbl: dict) -> list:
    """Dispatch one configured table spec -> [(table_meta, fields)]."""
    kind = tbl["kind"]
    handler = HARVESTERS.get(kind)
    if handler is None:
        return [({
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": tbl["url"],
            "format": kind, "http_status": "skipped",
            "notes": f"non-tabular/manual format: {kind}",
        }, [])]
    try:
        return handler(client, tbl)
    except Exception as e:
        logger.warning("Harvest failed for %s (%s): %s", tbl["name"],
                       tbl["url"], e)
        return [({
            "table_key": tbl["key"], "year_label": tbl["year"],
            "table_name": tbl["name"], "table_url": tbl["url"],
            "format": kind, "http_status": f"err:{type(e).__name__}",
            "notes": str(e)[:160],
        }, [])]


def harvest_source(src: dict) -> tuple:
    """Harvest all configured tables for one source (safe for threads)."""
    results = []
    with httpx.Client(headers=HEADERS, timeout=TIMEOUT,
                      follow_redirects=True) as client:
        for tbl in src.get("tables", []):
            results.extend(harvest_table(client, tbl))
    return src, results


def read_feed(src: dict, years=()) -> tuple:
    """
    One catalog entry as its portal has it now: (tables, {table_key: columns},
    tables that could not be read). Looks for the table of a year in `years`
    that the catalog does not list yet.
    """
    def _read(todo):
        with concurrent.futures.ThreadPoolExecutor(6) as pool:
            parts = pool.map(lambda t: harvest_source({**src, "tables": [t]})[1], todo)
            return [table for part in parts for table in part]

    found = _read(src["tables"])
    unread = {meta["table_key"] for meta, fields in found if not fields}
    if unread:
        again = [t for t in src["tables"] if any(k.startswith(t["key"]) for k in unread)]
        found = [(m, f) for m, f in found if f] + _read(again)
    tables = {m["table_key"]: {"row_count": None, **m} for m, f in found if f}
    columns = {m["table_key"]: f for m, f in found if f}
    with httpx.Client(headers=HEADERS, timeout=TIMEOUT, follow_redirects=True) as client:
        for year in years:
            if tables and not normalize.tables_to_read(
                    src["source_id"], list(tables.values()), year, True):
                try:
                    newer = _same_table_next_year(client, src, list(tables.values()), year)
                except (httpx.HTTPError, ValueError, KeyError):
                    newer = []
                for meta, fields in newer:
                    tables[meta["table_key"]] = {"row_count": None, **meta}
                    columns[meta["table_key"]] = fields
    return list(tables.values()), columns, [
        m for m, f in found if not f and m["table_key"] not in tables]


def seed_normalization_map(conn) -> None:
    """Persist every raw_name -> canonical_field mapping seen in the DB."""
    rows = conn.execute(
        "SELECT DISTINCT raw_name FROM schema_fields_311"
    ).fetchall()
    for (raw_name,) in rows:
        tok = canonical.normalize_token(raw_name)
        canon, group, note = canonical.normalize_field_name(raw_name)
        if canon:
            conn.execute(
                "INSERT OR REPLACE INTO normalization_map_311 "
                "(raw_name_norm, canonical_field, semantic_group, rule_note) "
                "VALUES (?, ?, ?, ?)",
                (tok, canon, group, note),
            )


def run(db_path: Path = None, only_sources=None, workers: int = 8) -> dict:
    """Harvest schemas for all (or selected) sources into us_311.db."""
    catalog = load_catalog()
    if only_sources:
        wanted = set(only_sources)
        catalog = [s for s in catalog if s["source_id"] in wanted]
    conn = db.connect(db_path)
    try:
        with concurrent.futures.ThreadPoolExecutor(
                max_workers=workers) as pool:
            futures = [pool.submit(harvest_source, src) for src in catalog]
            for fut in concurrent.futures.as_completed(futures):
                src, table_results = fut.result()
                ok_tables = [m for m, f in table_results if f]
                total_rows = sum(
                    m["row_count"] for m, _ in table_results
                    if isinstance(m.get("row_count"), int)
                ) or None
                years = sorted({
                    int(y) for m, _ in table_results
                    for y in re.findall(r"\b(20\d\d)\b",
                                        str(m.get("year_label") or ""))
                })
                db.upsert_source(conn, {
                    **src,
                    "api_url": src["tables"][0]["url"]
                    if src.get("tables") else None,
                    "first_year": years[0] if years else None,
                    "last_year": years[-1] if years else None,
                    "total_rows": total_rows,
                    "http_status": "200" if ok_tables else (
                        table_results[0][0].get("http_status")
                        if table_results else "none"
                    ),
                })
                for meta, fields in table_results:
                    db.upsert_table(conn, {
                        **meta, "source_id": src["source_id"],
                    })
                    if fields:
                        db.replace_table_fields(
                            conn, src["source_id"], meta["table_key"],
                            meta["year_label"], fields,
                        )
                conn.commit()
        seed_normalization_map(conn)
        conn.commit()
        return db.summary(conn)
    finally:
        conn.close()


def _same_table_next_year(client: httpx.Client, src: dict, tables: list,
                          year: int) -> list:
    """
    Look for the table of a new year next to a feed's older yearly tables: the
    same address, layer name or dataset name with only the year changed.
    """
    dated = sorted(
        (t for t in tables if year_files.finished_year(t) not in ("", str(year))),
        key=lambda t: t["year_label"], reverse=True,
    )
    for tbl in dated[:3]:
        old, new, urls = tbl["year_label"], str(year), []
        name = (tbl["table_name"] or "").replace(old, new)
        if old in tbl["table_url"]:
            urls.append(tbl["table_url"].replace(old, new))
        elif tbl["format"] == "arcgis":
            service = tbl["table_url"].rstrip("/").rsplit("/", 1)[0]
            layers = client.get(f"{service}?f=json").json().get("layers") or []
            urls += [f"{service}/{x['id']}" for x in layers if x.get("name") == name]
        elif tbl["format"] == "socrata":
            host = tbl["table_url"].split("/api/", 1)[0]
            found = client.get(f"{host}/api/catalog/v1", params={
                "domains": host.split("//", 1)[1], "q": name, "limit": "20",
            }).json().get("results") or []
            urls += [
                f"{host}/api/views/{x['resource']['id']}.json" for x in found
                if x["resource"].get("name") == name
            ]
        for url in urls:
            meta, fields = next(iter(harvest_table(client, {
                "key": f"{year}_found", "year": new, "name": name, "url": url,
                "kind": tbl["format"],
            })), (None, []))
            slots = metrics.choose_canonical_columns(fields)
            if {"created_at", "category"} <= set(slots):
                logger.info("New %d table for %s: %s", year, src["source_id"], url)
                return [(meta, fields)]
    return []


def _reread_source(src: dict, tables: list, years) -> list:
    """
    New and changed tables of one feed: [(table record, columns), ...]. Reads
    only the tables that `years` will be extracted from.
    """
    known = {t["table_key"]: t for t in tables}
    out = []
    with httpx.Client(headers=HEADERS, timeout=TIMEOUT,
                      follow_redirects=True) as client:
        if (src.get("access_method") or "").lower() == "ckan" and src.get("api_url"):
            for meta in _ckan_files(client, {
                    "url": src["api_url"], "key": "ckan", "year": "multi"}):
                part = meta["table_key"].rsplit("_", 1)[1]
                old = next((t for k, t in known.items()
                            if t["format"] == "ckan_csv" and k.endswith(part)), None)
                # A file keeps its ID but may move to a new address.
                known[old["table_key"] if old else meta["table_key"]] = {
                    **meta, **({"table_key": old["table_key"], "row_count": None,
                                "year_label": old["year_label"]} if old else {}),
                }
        wanted = {}
        for year in years:
            have = list(known.values())
            if any(year_files.finished_year(t) for t in have) and not any(
                    year_files.finished_year(t) == str(year) for t in have):
                for meta, fields in _same_table_next_year(client, src, have, year):
                    out.append((meta, fields))
                    known[meta["table_key"]] = meta
            for t in normalize.tables_to_read(
                    src["source_id"], list(known.values()), year, True):
                wanted[t["table_key"]] = known[t["table_key"]]
        done = {meta["table_key"] for meta, _ in out}
        for key, t in wanted.items():
            if key in done:
                continue
            fmt = (t["format"] or src.get("access_method") or "").lower()
            for meta, fields in harvest_table(client, {
                "key": key, "year": t["year_label"], "name": t["table_name"],
                "url": t["table_url"], "kind": fmt, "columns": t.get("columns"),
            }):
                out.append(({**meta, "table_key": key, "format": t["format"],
                             "last_modified": meta.get("last_modified")
                             or t.get("last_modified")}, fields))
    return out


def _keep_archived_columns(conn, source_id: str, key: str, names: set) -> None:
    """
    When a publisher renames or removes columns, give the files we already
    hold their own copy of the old column list, so downloads can still read
    them.
    """
    old = {r[0] for r in conn.execute(
        "SELECT raw_name FROM schema_fields_311 "
        "WHERE source_id = ? AND table_key = ?", (source_id, key))}
    held = conn.execute(
        "SELECT COUNT(*) FROM archives_311 WHERE source_id = ? "
        "AND table_key = ? AND extract_status = 'ok'", (source_id, key),
    ).fetchone()[0]
    if not held or old <= names:
        return
    copy = f"{key}{db.ARCHIVED_COLUMNS}{db.now_iso()[:10]}"
    for table in ("source_tables_311", "schema_fields_311"):
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})")]
        pick = ", ".join("?" if c == "table_key" else c for c in cols)
        conn.execute(
            f"INSERT OR REPLACE INTO {table} ({', '.join(cols)}) "
            f"SELECT {pick} FROM {table} WHERE source_id = ? AND table_key = ?",
            (copy, source_id, key),
        )
    for table in ("archives_311", "field_profiles_311"):
        conn.execute(
            f"UPDATE {table} SET table_key = ? WHERE source_id = ? AND table_key = ?",
            (copy, source_id, key),
        )


def refresh_db_schemas(db_path: Path = None, only_sources=None,
                       workers: int = 6, years=()) -> dict:
    """
    Re-read the columns of the tables that `years` will be extracted from, and
    add yearly tables published since the last run. Tables of other years stay
    as they were captured.
    """
    conn = db.connect(db_path)
    try:
        sources = {
            r["source_id"]: dict(r)
            for r in conn.execute("SELECT * FROM sources_311")
            if not only_sources or r["source_id"] in set(only_sources)
        }
        tables, columns = {}, {}
        for r in conn.execute(
            "SELECT source_id, table_key, raw_name FROM schema_fields_311 "
            "ORDER BY field_index"
        ):
            columns.setdefault((r[0], r[1]), []).append(r[2])
        for r in conn.execute("SELECT * FROM source_tables_311"):
            cols = columns.get((r["source_id"], r["table_key"]))
            if cols and db.ARCHIVED_COLUMNS not in r["table_key"]:
                tables.setdefault(r["source_id"], []).append(
                    {**dict(r), "columns": cols})

        updated, unread = 0, {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(_reread_source, src, tables[sid], years): sid
                for sid, src in sources.items() if sid in tables
            }
            for future in concurrent.futures.as_completed(futures):
                sid = futures[future]
                try:
                    results = future.result()
                except (httpx.HTTPError, ValueError, KeyError) as exc:
                    unread[sid] = type(exc).__name__
                    continue
                for meta, fields in results:
                    if not fields:
                        unread[sid] = meta.get("http_status")
                        continue
                    key = meta["table_key"]
                    names = [f["raw_name"] for f in fields]
                    if (meta["format"] or "") in ("json", "open311"):
                        # Columns are only known from a sample of requests.
                        fields = fields + [
                            {"raw_name": c, "canonical_field":
                                canonical.normalize_field_name(c)[0]}
                            for c in columns.get((sid, key), ()) if c not in names
                        ]
                    _keep_archived_columns(
                        conn, sid, key, {f["raw_name"] for f in fields})
                    db.upsert_table(conn, {**meta, "source_id": sid,
                                           "field_count": len(fields)})
                    db.replace_table_fields(
                        conn, sid, key, meta["year_label"], fields)
                    updated += 1
                conn.commit()
        seed_normalization_map(conn)
        conn.commit()
        return {**db.summary(conn), "refreshed_tables": updated, "unread": unread}
    finally:
        conn.close()


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(
        description="Harvest schemas for all US 311 open datasets."
    )
    parser.add_argument("--source", action="append",
                        help="restrict to specific source_id(s)")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--db", type=Path, default=None)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    print(json.dumps(run(args.db, args.source, args.workers), indent=2))


if __name__ == "__main__":
    main()
