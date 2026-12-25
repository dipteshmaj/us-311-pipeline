"""
Constant-schema per-call 311 row exporter (streaming CSV & Zstandard Parquet).

Every official municipal open-data city exports the EXACT same 26 canonical
columns (including durable per-row `source_attribution`) so researchers can
concatenate multiple US cities directly without per-city column renaming.
Free-text notes, street addresses, photos, contact PII, employee names, and
unmapped columns are never read from the Parquet archive.
"""

import csv
from datetime import datetime
import io
from pathlib import Path
import re
import sqlite3
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from . import canonical, metrics, queries

CANONICAL_ROW_COLUMNS = (
    "place_geoid",
    "city",
    "state",
    "dataset_year",
    "request_id",
    "created_at",
    "closed_at",
    "updated_at",
    "due_at",
    "days_to_close",
    "status",
    "canonical_status",
    "category",
    "canonical_category",
    "subcategory",
    "agency",
    "channel",
    "canonical_channel",
    "priority",
    "sla_ontime",
    "zip_code",
    "neighborhood",
    "ward_district",
    "latitude",
    "longitude",
    "source_attribution",
)

_PASSTHROUGH_SLOTS = (
    "request_id", "created_at", "closed_at", "updated_at", "due_at",
    "status", "category", "subcategory", "agency", "channel",
    "priority", "sla_ontime", "zip_code", "neighborhood", "ward_district",
    "latitude", "longitude", "geometry",
)

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PHONE_RE = re.compile(r"(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}")
_ZIP5_RE = re.compile(r"\b(\d{5})\b")
_COORD_PAIR_RE = re.compile(r"(-?\d+\.\d+)[\s,]+(-?\d+\.\d+)")

_PARQUET_SCHEMA = pa.schema([
    pa.field("place_geoid", pa.string()),
    pa.field("city", pa.string()),
    pa.field("state", pa.string()),
    pa.field("dataset_year", pa.int32()),
    pa.field("request_id", pa.string()),
    pa.field("created_at", pa.string()),
    pa.field("closed_at", pa.string()),
    pa.field("updated_at", pa.string()),
    pa.field("due_at", pa.string()),
    pa.field("days_to_close", pa.float64()),
    pa.field("status", pa.string()),
    pa.field("canonical_status", pa.string()),
    pa.field("category", pa.string()),
    pa.field("canonical_category", pa.string()),
    pa.field("subcategory", pa.string()),
    pa.field("agency", pa.string()),
    pa.field("channel", pa.string()),
    pa.field("canonical_channel", pa.string()),
    pa.field("priority", pa.string()),
    pa.field("sla_ontime", pa.string()),
    pa.field("zip_code", pa.string()),
    pa.field("neighborhood", pa.string()),
    pa.field("ward_district", pa.string()),
    pa.field("latitude", pa.float64()),
    pa.field("longitude", pa.float64()),
    pa.field("source_attribution", pa.string()),
])

_UNSAFE_EXPORT_AGENCY_TOKENS = frozenset({
    "assignee_name", "assignee", "assigned_user", "staff_name",
    "employee_name", "inspector_name",
})
_UNSAFE_EXPORT_SUBCATEGORY_TOKENS = frozenset({
    "detail", "details", "additional_details", "request_detail",
    "problem_detail", "service_details", "type_detail",
})
_NARRATIVE_EXPORT_CATEGORY_TOKENS = frozenset({
    "summary", "case_summary", "description", "issue_description",
    "request_description",
})


_NULL_TOKENS = frozenset({"none", "null", "nan", "n/a", "na"})
_ISO_FAST_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}")


def _clean_str(val, max_len: int = 120):
    if val is None:
        return None
    s = val.strip() if isinstance(val, str) else str(val).strip()
    if not s or (len(s) <= 4 and s.lower() in _NULL_TOKENS):
        return None
    if "@" in s and _EMAIL_RE.search(s):
        s = _EMAIL_RE.sub("[redacted]", s)
    if len(s) >= 10 and _PHONE_RE.search(s):
        s = _PHONE_RE.sub("[redacted]", s)
    return s[:max_len]


def _iso_ts(val):
    if val is None:
        return None, None
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None, None
        if len(s) >= 19 and _ISO_FAST_RE.match(s):
            try:
                iso_base = s[:10] + "T" + s[11:19]
                return datetime.fromisoformat(iso_base), iso_base + "Z"
            except ValueError:
                pass
    dt = metrics.parse_timestamp(val)
    if dt is not None:
        return dt.replace(tzinfo=None), dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return None, _clean_str(val, 40)


# Housing and homelessness requests can point to one household or person. The
# category alone misses some (New York's housing agency also files "ELECTRIC"),
# so the city's own labels and the agency count too.
_SENSITIVE_COARSEN_BUCKETS = frozenset({
    "homelessness_encampments",
    "housing_buildings",
})
_SENSITIVE_TEXT_RE = re.compile(
    r"housing|homeless|unhoused|encampment|shelter|tenant|landlord|"
    r"\brent(al)?s?\b|\btents?\b|\bheat|hot\s*water",
    re.I,
)


def _sensitive_rows(buckets: list, *text_columns) -> list:
    """Flag rows that must lose exact places, times and request IDs."""
    cache = {None: False}

    def _names_it(val):
        if val not in cache:
            cache[val] = bool(_SENSITIVE_TEXT_RE.search(val))
        return cache[val]

    return [
        bucket in _SENSITIVE_COARSEN_BUCKETS or any(_names_it(t) for t in texts)
        for bucket, *texts in zip(buckets, *text_columns)
    ]


def _day_only(values: list, sensitive: list) -> list:
    """Cut the time of day from sensitive rows: it would identify the row."""
    return [v[:10] if hide and v else v for v, hide in zip(values, sensitive)]

# Served cities governed by Share-Alike licenses (ODbL 1.0 / CC BY-SA 4.0):
# standalone single-city downloads only; embedded in every row & Parquet metadata.
SHARE_ALIKE_LICENSES = {
    "2562535": ("ODbL 1.0", "https://opendatacommons.org/licenses/odbl/1-0/"),      # Somerville, MA
    "3916000": ("ODbL 1.0", "https://opendatacommons.org/licenses/odbl/1-0/"),      # Cleveland, OH
    "3710740": ("ODbL 1.0", "https://opendatacommons.org/licenses/odbl/1-0/"),      # Cary, NC
    "1245000": ("CC BY-SA 4.0", "https://creativecommons.org/licenses/by-sa/4.0/"),  # Miami, FL
}
SHARE_ALIKE_PLACE_GEOIDS = frozenset(SHARE_ALIKE_LICENSES)
ODBL_PLACE_GEOIDS = SHARE_ALIKE_PLACE_GEOIDS
_ODBL_PLACE_GEOIDS = SHARE_ALIKE_PLACE_GEOIDS

# Explicit attribution / modified-data disclaimer tags required by publisher ToU.
_EXTRA_ATTRIBUTION_TAGS = {
    "1714000": (
        "Data modified from original source www.cityofchicago.org; "
        "City of Chicago makes no claims regarding modified data"
    ),
    "1571550": (
        "Data modified from original source data.Honolulu.gov; "
        "City & County of Honolulu does not vouch for modified data"
    ),
    "2404000": "CC BY 3.0: https://creativecommons.org/licenses/by/3.0/",
    "3712000": "CC BY 4.0: https://creativecommons.org/licenses/by/4.0/",
    "1342425": "CC BY 4.0: https://creativecommons.org/licenses/by/4.0/",
    "0473000": "CC BY 4.0: https://creativecommons.org/licenses/by/4.0/",
    "2582000": "Acknowledgment: City of Worcester, MA",
}


def _format_attribution(place_geoid: str, city: str, state: str,
                        source_attribution: str = None) -> str:
    base = source_attribution or f"{city}, {state}"
    sa = SHARE_ALIKE_LICENSES.get(place_geoid)
    if sa and sa[0] not in base:
        return f"{base} [{sa[0]}: {sa[1]}]"
    extra = _EXTRA_ATTRIBUTION_TAGS.get(place_geoid)
    if extra and extra[:20] not in base:
        return f"{base} [{extra}]"
    return base


def _valid_coord(lat_v, lon_v):
    if lat_v is None or lon_v is None:
        return None, None
    try:
        lat = float(lat_v)
        lon = float(lon_v)
    except (TypeError, ValueError):
        return None, None
    if 17.0 <= lat <= 72.0 and -180.0 <= lon <= -64.0:
        return round(lat, 6), round(lon, 6)
    return None, None


def _parse_geom_coord(val):
    """Extract a valid US (lat, lon) pair from a combined geometry string."""
    if val is None:
        return None, None
    m = _COORD_PAIR_RE.search(val if isinstance(val, str) else str(val))
    if not m:
        return None, None
    la, lo = _valid_coord(m.group(1), m.group(2))
    if la is not None:
        return la, lo
    return _valid_coord(m.group(2), m.group(1))


def _select_slot_map(fields: list, pq_names: set) -> dict:
    """Resolve canonical slot -> raw Parquet column name using MetricsAccumulator."""
    usable = []
    for f in fields or ():
        rn = f.get("raw_name")
        if rn not in pq_names:
            continue
        tok = canonical.normalize_token(rn)
        if f.get("canonical_field") == "agency" and tok in _UNSAFE_EXPORT_AGENCY_TOKENS:
            continue
        if f.get("canonical_field") == "subcategory" and tok in _UNSAFE_EXPORT_SUBCATEGORY_TOKENS:
            continue
        usable.append(f)
    slots = metrics.MetricsAccumulator(usable).slots
    if "latitude" not in slots and "_geom_lat" in pq_names:
        slots["latitude"] = "_geom_lat"
    if "longitude" not in slots and "_geom_lon" in pq_names:
        slots["longitude"] = "_geom_lon"
    return {k: v for k, v in slots.items() if k in _PASSTHROUGH_SLOTS and v in pq_names}


def _suppress_raw_category(slots: dict) -> bool:
    """Suppress raw narrative category text while keeping controlled buckets."""
    cat_col = slots.get("category")
    if not cat_col:
        return False
    return canonical.normalize_token(cat_col) in _NARRATIVE_EXPORT_CATEGORY_TOKENS


def iter_normalized_batches(
    parquet_path: Path,
    fields: list,
    place_geoid: str,
    city: str,
    state: str,
    year: int,
    batch_size: int = 10000,
    source_attribution: str = None,
):
    """Yield columnar dicts matching `CANONICAL_ROW_COLUMNS` in bounded batches."""
    pf = pq.ParquetFile(str(parquet_path))
    pq_names = set(pf.schema_arrow.names)
    slots = _select_slot_map(fields, pq_names)
    read_cols = sorted(set(slots.values()))

    # Per-stream memoization for low-cardinality categorical/text columns
    st_cache = {}
    cat_cache = {}
    ch_cache = {}
    str_cache = {}

    def _cached_str(val, max_len: int):
        if val is None:
            return None
        key = (val, max_len)
        res = str_cache.get(key)
        if res is None and key not in str_cache:
            res = _clean_str(val, max_len)
            if len(str_cache) < 50_000:
                str_cache[key] = res
        return res

    def _cached_status(raw_st):
        if raw_st is None:
            return None
        res = st_cache.get(raw_st)
        if res is None:
            res = metrics.classify_status(raw_st)
            st_cache[raw_st] = res
        return res

    def _cached_cat(raw_cat):
        if raw_cat is None:
            return None
        res = cat_cache.get(raw_cat)
        if res is None:
            res = canonical.normalize_category(raw_cat)
            cat_cache[raw_cat] = res
        return res

    def _cached_chan(raw_ch):
        if raw_ch is None:
            return None
        res = ch_cache.get(raw_ch)
        if res is None:
            res = metrics.classify_channel(raw_ch)
            ch_cache[raw_ch] = res
        return res

    batch_iter = (
        pf.iter_batches(batch_size=batch_size, columns=read_cols)
        if read_cols else pf.iter_batches(
            batch_size=batch_size, columns=[pf.schema_arrow.names[0]]
        )
    )
    for batch in batch_iter:
        cols_in = batch.to_pydict()
        n = batch.num_rows
        if not n:
            continue
        empty_col = [None] * n

        def _col(slot_name, _cols=cols_in):
            return _cols[slots[slot_name]] if slot_name in slots else None

        in_id, in_cr, in_cl = _col("request_id"), _col("created_at"), _col("closed_at")
        in_up, in_du, in_st = _col("updated_at"), _col("due_at"), _col("status")
        in_ca, in_sc, in_ag = _col("category"), _col("subcategory"), _col("agency")
        in_ch, in_pr, in_sl = _col("channel"), _col("priority"), _col("sla_ontime")
        in_zp, in_nb, in_wd = _col("zip_code"), _col("neighborhood"), _col("ward_district")
        in_la, in_lo, in_gm = _col("latitude"), _col("longitude"), _col("geometry")

        o_cr = [None] * n
        o_cl = [None] * n
        o_dy = [None] * n
        if in_cr is not None or in_cl is not None:
            for i in range(n):
                dt_cr, iso_cr = _iso_ts(in_cr[i]) if in_cr is not None else (None, None)
                dt_cl, iso_cl = _iso_ts(in_cl[i]) if in_cl is not None else (None, None)
                o_cr[i] = iso_cr
                o_cl[i] = iso_cl
                if dt_cr is not None and dt_cl is not None:
                    diff = metrics.days_between(dt_cr, dt_cl)
                    if 0.0 <= diff <= 3650.0:
                        o_dy[i] = round(diff, 3)

        o_up = [_iso_ts(v)[1] for v in in_up] if in_up is not None else empty_col
        o_du = [_iso_ts(v)[1] for v in in_du] if in_du is not None else empty_col
        o_st = [_cached_str(v, 60) for v in in_st] if in_st is not None else empty_col
        o_cst = [_cached_status(v) for v in o_st] if in_st is not None else empty_col
        o_ca_raw = [_cached_str(v, 120) for v in in_ca] if in_ca is not None else empty_col
        o_cca = [_cached_cat(v) for v in o_ca_raw] if in_ca is not None else empty_col
        o_ca = empty_col if _suppress_raw_category(slots) else o_ca_raw
        o_ch = [_cached_str(v, 60) for v in in_ch] if in_ch is not None else empty_col
        o_cch = [_cached_chan(v) for v in o_ch] if in_ch is not None else empty_col

        o_sc = [_cached_str(v, 120) for v in in_sc] if in_sc is not None else empty_col
        o_ag = [_cached_str(v, 100) for v in in_ag] if in_ag is not None else empty_col
        hide = _sensitive_rows(o_cca, o_ca_raw, o_sc, o_ag)
        o_cr, o_cl = _day_only(o_cr, hide), _day_only(o_cl, hide)
        o_up, o_du = _day_only(o_up, hide), _day_only(o_du, hide)
        o_dy = [
            float(round(d)) if h and d is not None else d
            for d, h in zip(o_dy, hide)
        ]

        if in_zp is not None:
            o_zp = []
            for v in in_zp:
                if v is None:
                    o_zp.append(None)
                else:
                    m = _ZIP5_RE.search(str(v))
                    o_zp.append(m.group(1) if m else None)
        else:
            o_zp = empty_col

        if (in_la is not None and in_lo is not None) or in_gm is not None:
            o_la, o_lo = [None] * n, [None] * n
            for i in range(n):
                la, lo = (
                    _valid_coord(in_la[i], in_lo[i])
                    if (in_la is not None and in_lo is not None)
                    else (None, None)
                )
                if la is None and in_gm is not None:
                    la, lo = _parse_geom_coord(in_gm[i])
                if la is not None and hide[i]:
                    # 3 decimals: ~111 m lat, ~85 m lon at 40N.
                    la, lo = round(la, 3), round(lo, 3)
                o_la[i], o_lo[i] = la, lo
        else:
            o_la, o_lo = empty_col, empty_col

        if in_id is not None:
            o_id = [
                None if hide[i] else _clean_str(in_id[i], 80)
                for i in range(n)
            ]
        else:
            o_id = empty_col

        if in_sl is not None:
            o_sl = []
            for v in in_sl:
                s = _clean_str(v, 40)
                if s and (metrics.ONTIME_RE.match(s) or metrics.OVERDUE_RE.match(s)):
                    o_sl.append(s)
                else:
                    o_sl.append(None)
        else:
            o_sl = empty_col

        attr_text = _format_attribution(
            place_geoid, city, state, source_attribution,
        )
        yield {
            "place_geoid": [place_geoid] * n,
            "city": [city] * n,
            "state": [state] * n,
            "dataset_year": [int(year)] * n,
            "request_id": o_id,
            "created_at": o_cr,
            "closed_at": o_cl,
            "updated_at": o_up,
            "due_at": o_du,
            "days_to_close": o_dy,
            "status": o_st,
            "canonical_status": o_cst,
            "category": o_ca,
            "canonical_category": o_cca,
            "subcategory": o_sc,
            "agency": o_ag,
            "channel": o_ch,
            "canonical_channel": o_cch,
            "priority": [_cached_str(v, 40) for v in in_pr] if in_pr is not None else empty_col,
            "sla_ontime": o_sl,
            "zip_code": o_zp,
            "neighborhood": [_cached_str(v, 80) for v in in_nb] if in_nb is not None else empty_col,
            "ward_district": [_cached_str(v, 60) for v in in_wd] if in_wd is not None else empty_col,
            "latitude": o_la,
            "longitude": o_lo,
            "source_attribution": [attr_text] * n,
        }


def stream_normalized_csv(
    parquet_path: Path,
    fields: list,
    place_geoid: str,
    city: str,
    state: str,
    year: int,
    source_attribution: str = None,
):
    """Yield UTF-8 CSV chunks of constant-schema normalized per-call 311 rows."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(CANONICAL_ROW_COLUMNS)
    yield buf.getvalue().encode("utf-8")

    for col_batch in iter_normalized_batches(
        parquet_path, fields, place_geoid, city, state, year,
        source_attribution=source_attribution,
    ):
        buf = io.StringIO()
        writer = csv.writer(buf)
        n = len(col_batch["place_geoid"])
        cols = [col_batch[c] for c in CANONICAL_ROW_COLUMNS]
        for i in range(n):
            writer.writerow(
                "" if cols[j][i] is None else cols[j][i]
                for j in range(len(CANONICAL_ROW_COLUMNS))
            )
        yield buf.getvalue().encode("utf-8")


def build_normalized_parquet_bytes(
    parquet_path: Path,
    fields: list,
    place_geoid: str,
    city: str,
    state: str,
    year: int,
    source_meta: dict = None,
) -> bytes:
    """Build Zstandard Parquet of constant-schema normalized 311 rows + attribution."""
    meta = {
        b"portal": b"https://kripon.com/us",
        b"schema_version": b"kripon-311-canonical-v1",
        b"place_geoid": str(place_geoid).encode("utf-8"),
        b"city": str(city).encode("utf-8"),
        b"state": str(state).encode("utf-8"),
        b"dataset_year": str(year).encode("utf-8"),
    }
    if source_meta:
        if source_meta.get("dataset_name"):
            meta[b"source_dataset"] = str(source_meta["dataset_name"]).encode("utf-8")
        if source_meta.get("dataset_url"):
            meta[b"source_url"] = str(source_meta["dataset_url"]).encode("utf-8")
        if source_meta.get("platform"):
            meta[b"source_platform"] = str(source_meta["platform"]).encode("utf-8")

    schema = _PARQUET_SCHEMA.with_metadata(meta)
    src_url = (source_meta or {}).get("dataset_url") or ""
    attr_val = f"{city}, {state} ({src_url})" if src_url else f"{city}, {state}"
    buf = io.BytesIO()
    with pq.ParquetWriter(buf, schema, compression="zstd") as writer:
        wrote_any = False
        for col_batch in iter_normalized_batches(
            parquet_path, fields, place_geoid, city, state, year,
            source_attribution=attr_val,
        ):
            arrays = [
                pa.array(col_batch[f.name], type=f.type) for f in _PARQUET_SCHEMA
            ]
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
            wrote_any = True
        if not wrote_any:
            empty = [pa.array([], type=f.type) for f in _PARQUET_SCHEMA]
            writer.write_table(pa.Table.from_arrays(empty, schema=schema))
    return buf.getvalue()


def stream_multi_city_csv(city_specs: list):
    """Stream one combined 26-column normalized CSV across multiple cities."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(CANONICAL_ROW_COLUMNS)
    yield buf.getvalue().encode("utf-8")

    ncols = len(CANONICAL_ROW_COLUMNS)
    for spec in city_specs:
        for col_batch in iter_normalized_batches(
            spec["parquet_path"],
            spec["fields"],
            spec["place_geoid"],
            spec["city"],
            spec["state"],
            spec["year"],
            source_attribution=spec.get("source_attribution"),
        ):
            buf = io.StringIO()
            writer = csv.writer(buf)
            n = len(col_batch["place_geoid"])
            cols = [col_batch[c] for c in CANONICAL_ROW_COLUMNS]
            for i in range(n):
                writer.writerow(
                    "" if cols[j][i] is None else cols[j][i]
                    for j in range(ncols)
                )
            yield buf.getvalue().encode("utf-8")


def stream_multi_city_parquet(city_specs: list, chunk_size: int = 262_144):
    """Build and stream a single Zstandard Parquet file across multiple cities."""
    meta = {
        b"portal": b"https://kripon.com/us",
        b"schema_version": b"kripon-311-canonical-v1",
        b"city_count": str(len(city_specs)).encode("utf-8"),
    }
    if len(city_specs) == 1:
        only = city_specs[0]
        meta[b"place_geoid"] = str(only["place_geoid"]).encode("utf-8")
        meta[b"city"] = str(only["city"]).encode("utf-8")
        meta[b"state"] = str(only["state"]).encode("utf-8")
        meta[b"dataset_year"] = str(only["year"]).encode("utf-8")
        src_meta = only.get("source_meta") or {}
        if src_meta.get("dataset_name"):
            meta[b"source_dataset"] = str(src_meta["dataset_name"]).encode("utf-8")
        if src_meta.get("dataset_url"):
            meta[b"source_url"] = str(src_meta["dataset_url"]).encode("utf-8")
        if src_meta.get("platform"):
            meta[b"source_platform"] = str(src_meta["platform"]).encode("utf-8")

    schema = _PARQUET_SCHEMA.with_metadata(meta)
    with tempfile.SpooledTemporaryFile(max_size=16 * 1024 * 1024) as tmp:
        with pq.ParquetWriter(tmp, schema, compression="zstd") as writer:
            wrote_any = False
            for spec in city_specs:
                for col_batch in iter_normalized_batches(
                    spec["parquet_path"],
                    spec["fields"],
                    spec["place_geoid"],
                    spec["city"],
                    spec["state"],
                    spec["year"],
                    source_attribution=spec.get("source_attribution"),
                ):
                    arrays = [
                        pa.array(col_batch[f.name], type=f.type)
                        for f in _PARQUET_SCHEMA
                    ]
                    writer.write_table(
                        pa.Table.from_arrays(arrays, schema=schema)
                    )
                    wrote_any = True
            if not wrote_any:
                empty = [pa.array([], type=f.type) for f in _PARQUET_SCHEMA]
                writer.write_table(pa.Table.from_arrays(empty, schema=schema))
        tmp.seek(0)
        while True:
            chunk = tmp.read(chunk_size)
            if not chunk:
                break
            yield chunk


def downloadable_cities() -> list:
    """List every non-restricted city with a downloadable per-call 311 archive."""
    path = queries.db_path()
    if not path.exists():
        return []
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        lcy = queries.latest_complete_year()
        rows = conn.execute(
            "SELECT s.source_id, s.place_geoid, s.jurisdiction, s.state, "
            "s.access_method, s.api_url, s.dataset_url, s.dataset_name, "
            "s.parse_notes, a.year, a.table_key, a.parquet_path, "
            "a.rows_archived, a.total_year_rows "
            "FROM archives_311 a "
            "JOIN sources_311 s ON s.source_id = a.source_id "
            "WHERE LENGTH(s.place_geoid) = 7 AND a.extract_status = 'ok' "
            "AND a.parquet_path IS NOT NULL "
            "ORDER BY s.place_geoid, "
            f"{queries.ARCHIVE_ORDER}",
            (lcy,),
        ).fetchall()
        picked = {}
        for r in rows:
            picked.setdefault(r["place_geoid"], dict(r))

        fields_by_key = {}
        for r in conn.execute(
            "SELECT source_id, table_key, raw_name FROM schema_fields_311"
        ).fetchall():
            fields_by_key.setdefault(
                (r["source_id"], r["table_key"]), []
            ).append({"raw_name": r["raw_name"]})

        out = []
        for gid, rec in picked.items():
            attrs = fields_by_key.get((rec["source_id"], rec["table_key"]), ())
            if queries.is_redistribution_restricted(rec, attrs):
                continue
            if not Path(rec["parquet_path"]).exists():
                continue
            sa = SHARE_ALIKE_LICENSES.get(gid)
            out.append({
                "place_geoid": gid,
                "city": rec["jurisdiction"],
                "state": rec["state"] or "",
                "year": rec["year"],
                "rows_archived": rec["rows_archived"],
                "total_year_rows": rec["total_year_rows"],
                "sampling_mode": queries.sampling_mode(
                    rec["access_method"], rec["rows_archived"],
                    rec["total_year_rows"],
                ),
                "odbl": sa is not None,
                "share_alike": sa is not None,
                "license_label": sa[0] if sa else None,
            })
        out.sort(key=lambda item: (item["city"].lower(), item["state"]))
        return out
    except sqlite3.Error:
        return []
    finally:
        conn.close()
