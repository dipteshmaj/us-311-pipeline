"""
One Parquet archive per calendar year.

Annual metrics need a file that holds exactly one year. Two publishing habits
break that: a year split across several tables (Los Angeles changed systems in
March 2025), and a single table that holds every year. This module joins the
first kind and splits the second kind by the year each request was created.
It also keeps requests that a publisher stops listing after we archived them.
"""

from datetime import datetime
from pathlib import Path
import re

from . import metrics
from .metrics import pa, pq

# pylint: disable=no-member  # pyarrow.compute builds its functions at import
try:
    import numpy as np
    import pyarrow.compute as pc
except ImportError:  # pragma: no cover - optional when only running schema tests
    np = pc = None

BATCH_ROWS = 50_000
MIN_YEAR_ROWS = 25
_UUID_RE = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")

# Years that need specific tables, named by a part of their address: either the
# publisher splits the year across several tables, or the table that covers it
# is not the one its label suggests.
YEAR_TABLES = {
    # Salesforce cases since March 2025, then the old system's requests.
    ("city_0644000", 2025): ("73a2-6ar5", "h73f-gn57"),
    # Boston moved to a new system between August 2025 and November 2026.
    ("city_2507000", 2025): ("resource/9d7c2214-", "resource/254adca6-"),
    ("city_2507000", 2026): ("resource/254adca6-", "resource/1a0b420d-"),
    ("city_4261000", 2025): ("5202679a-d243-402e-b82a-63189995a942",),
}

# Feeds that always spread a year over several tables. San Diego files closed
# requests by the year they closed and open ones separately; the next year's
# file does not exist until January. Prince George's County still lists a few
# requests of its old system beside the new one.
SPLIT_FILES = {
    "city_0666000": (
        "closed_{0}_datasd", "requests_open_datasd", "closed_{1}_datasd",
    ),
    "county_24033": ("2ywx-ipcd", "8nyi-qgn7"),
}

# Feeds that cover a wider area than the place they are listed under. Hialeah
# has no feed of its own; these are the county's requests inside the city.
ROW_FILTERS = {"city_1230000": "Municipality = 'HIALEAH'"}


def finished_year(table: dict) -> str:
    """
    The single year a table is limited to, or "" when it keeps growing. The
    stored label is not proof: it can be the year a feed was first read or
    digits from an ID, and a "current" table moves on every January.
    """
    label = (table["year_label"] or "").strip()
    if not re.fullmatch(r"20\d{2}", label):
        return ""
    address = _UUID_RE.sub("", table["table_url"].lower())
    if "current" in address or label not in f"{table['table_name']} {address}":
        return ""
    return label


def tables_for_year(source_id: str, year: int, tables: list) -> list:
    """Tables to join for `(source_id, year)`, or [] to use the usual pick."""
    names = YEAR_TABLES.get((source_id, year)) or tuple(
        name.format(year, year + 1) for name in SPLIT_FILES.get(source_id, ()))
    found = [
        next((t for t in tables if part in t["table_url"]), None)
        for part in names
    ]
    if source_id in SPLIT_FILES and found[-1] is None:
        found.pop()
    if None in found:
        return []
    # "all" makes each extractor filter on the creation date, not the label.
    return [{**t, "year_label": "all"} for t in found]


def _year_reader(created_col):
    """Return a cached function mapping raw creation values to their year."""
    cache = {}

    def _years(values):
        out = []
        for val in values:
            if val not in cache:
                if len(cache) > 500_000:
                    cache.clear()
                parsed = metrics.parse_timestamp(val)
                cache[val] = parsed.year if parsed else None
            out.append(cache[val])
        return out

    return _years if created_col else None


def years_in_file(path, fields: list) -> dict:
    """{year: rows} by creation date; the None key counts undated rows."""
    parquet = metrics.open_parquet(path)
    created = metrics.choose_canonical_columns(fields).get("created_at")
    if created not in parquet.schema_arrow.names:
        return {None: parquet.metadata.num_rows}
    read_years, out = _year_reader(created), {}
    for batch in parquet.iter_batches(batch_size=BATCH_ROWS, columns=[created]):
        for year in read_years(batch.column(0).to_pylist()):
            out[year] = out.get(year, 0) + 1
    return out


def holds_other_years(counts: dict, year: int) -> bool:
    """
    True when most rows are dated and over 1% belong to another year. A few
    always do: New Year's Eve requests stored in UTC.
    """
    dated = sum(n for y, n in counts.items() if y is not None)
    return (
        dated * 2 >= sum(counts.values())
        and dated - counts.get(year, 0) > 0.01 * dated
    )


def _column_plan(parts: list) -> tuple:
    """Rename later tables' columns to the first table's, slot by slot."""
    base = metrics.choose_canonical_columns(parts[0][1])
    plans, names = [], []
    for idx, (path, fields) in enumerate(parts):
        slots = metrics.choose_canonical_columns(fields)
        rename = {
            raw: base[slot] for slot, raw in slots.items()
            if idx and slot in base
        }
        plan = {}
        for col in pq.read_schema(str(path)).names:
            if metrics.is_pii_column(col):
                continue
            new = rename.get(col, col)
            if col not in rename and col in rename.values():
                new = f"{col}__{idx + 1}"
            plan[col] = new
            if new not in names:
                names.append(new)
        plans.append((path, plan, slots))
    return plans, names


def write_year(parts: list, year: int, out_path, last_mask=None) -> int:
    """
    Write the rows created in `year` from `parts` ([(path, fields), ...]) to
    one file, in the first part's column names. A request ID already seen in an
    earlier part is skipped. With `last_mask`, both parts already hold this
    year: the first is kept whole and the mask picks the rows of the last.
    Returns the number of rows written.
    """
    plans, names = _column_plan(parts)
    schema = pa.schema([(name, pa.string()) for name in names])
    seen, written = [], 0
    with pq.ParquetWriter(str(out_path), schema, compression="zstd") as writer:
        for idx, (path, plan, slots) in enumerate(plans):
            created, id_col = slots.get("created_at"), slots.get("request_id")
            read_years, parquet = _year_reader(created), metrics.open_parquet(path)
            mask = last_mask if idx == len(plans) - 1 else None
            if mask is None and seen and id_col:
                mask = pc.invert(pc.is_in(
                    parquet.read([id_col]).column(0),
                    value_set=pa.chunked_array(seen, pa.string()),
                    skip_nulls=True,
                )).combine_chunks()
            start = 0
            for batch in parquet.iter_batches(
                batch_size=BATCH_ROWS, columns=list(plan)
            ):
                keep = pa.array(
                    np.ones(batch.num_rows, bool) if last_mask is not None else
                    [y == year for y in read_years(batch.column(created).to_pylist())],
                    pa.bool_())
                if mask is not None:
                    keep = pc.and_(keep, mask.slice(start, batch.num_rows))
                start += batch.num_rows
                rows = batch.filter(keep)
                if last_mask is None and len(plans) > 1 and id_col:
                    seen.append(rows.column(id_col))
                cols = {plan[c]: rows.column(c) for c in plan}
                writer.write_table(pa.table({
                    n: cols.get(n, pa.nulls(rows.num_rows, pa.string()))
                    for n in names
                }, schema=schema))
                written += rows.num_rows
    return written


def _column(path, fields: list, slot: str, dtype, convert):
    """One slot of a file as a compact array, or None without that column."""
    col = metrics.choose_canonical_columns(fields).get(slot)
    parquet = metrics.open_parquet(path)
    if col not in parquet.schema_arrow.names:
        return None
    return np.concatenate([np.empty(0, dtype)] + [
        np.fromiter(map(convert, batch.column(0).to_pylist()), dtype, batch.num_rows)
        for batch in parquet.iter_batches(batch_size=BATCH_ROWS, columns=[col])
    ])


def _hash(value) -> int:
    return hash(value) if value else 0


def _seconds(value) -> float:
    made = metrics.parse_timestamp(value)
    return (made - datetime(1970, 1, 1)).total_seconds() if made else np.nan


def _is_in(values, pool):
    """np.isin without its extra copies: these arrays hold millions of rows."""
    if pool.size == 0:
        return np.zeros(len(values), bool)
    pool = np.sort(pool)
    return pool[np.minimum(np.searchsorted(pool, values), len(pool) - 1)] == values


def dropped_rows(new: tuple, old: tuple):
    """
    Mask of the rows in the `old` (path, fields) file that the `new` one no
    longer lists: some feeds show only recent or open requests. Rows are
    matched by request ID, and by creation date where the ID is empty. An old
    row from before the new list begins is also dropped when its ID now stands
    for a later request: one case can hold several. Without IDs, or when a
    feed gives an ID to another request on every upload, only that date counts.
    None when the rows have no dates either.
    """
    dates = [_column(*part, "created_at", np.int64, _hash) for part in (new, old)]
    if any(d is None for d in dates):
        return None
    ids = [_column(*part, "request_id", np.int64, _hash) for part in (new, old)]
    gone = None
    if not any(i is None for i in ids):
        listed = (ids[1] != 0) & _is_in(ids[1], ids[0])
        pairs = [i ^ (d * 1_000_003) for i, d in zip(ids, dates)]
        moved = listed & ~_is_in(pairs[1], pairs[0])
        if np.count_nonzero(moved) <= 0.01 * np.count_nonzero(listed) and listed.any():
            blank = (ids[1] == 0) & _is_in(dates[1], dates[0][ids[0] == 0])
            gone = ~(listed | blank)
            if not moved.any():
                return pa.array(gone)
    del ids, dates
    made = [_column(*part, "created_at", np.float64, _seconds) for part in (new, old)]
    listed = np.sort(made[0][~np.isnan(made[0])])
    if listed.size == 0:
        return None if gone is None else pa.array(gone)
    # A few old requests can stay on a list, so its start is where 1% are older.
    start = listed[len(listed) // 100]
    if gone is not None:
        return pa.array(gone | (moved & (made[1] < start)))
    return pa.array((made[1] < start) & ~_is_in(made[1], listed[listed < start]))


def split_file(path, fields: list, counts: dict, out_dir) -> dict:
    """
    Split a mixed file into {year: (path, rows)}. Years under MIN_YEAR_ROWS are
    skipped, unless that would leave nothing; then the largest year is kept.
    """
    years = {y: n for y, n in counts.items() if y}
    large = {y for y, n in years.items() if n >= MIN_YEAR_ROWS}
    stem = Path(path).stem.rsplit("_", 1)[0]
    out = {}
    for year in sorted(large or {max(years, key=years.get)}):
        target = Path(out_dir) / f"{stem}_{year}.parquet"
        out[year] = (target, write_year([(path, fields)], year, target))
    return out


def drop_contact_columns(path) -> list:
    """Rewrite a file without resident contact columns; returns those removed."""
    tmp = Path(path).with_suffix(".tmp")
    with metrics.open_parquet(path) as parquet:
        names = parquet.schema_arrow.names
        hidden = metrics.contact_columns(names)
        drop = [c for c in names if c in hidden]
        if drop:
            keep = [c for c in names if c not in drop]
            schema = pa.schema([parquet.schema_arrow.field(c) for c in keep])
            with pq.ParquetWriter(str(tmp), schema, compression="zstd") as writer:
                for batch in parquet.iter_batches(
                    batch_size=BATCH_ROWS, columns=keep
                ):
                    writer.write_batch(batch.select(keep))
    if drop:  # Windows cannot replace a file that is still open
        tmp.replace(path)
    return drop


def accumulate(path, fields: list, acc=None):
    """
    A MetricsAccumulator of one archived file. `acc` may already hold the
    file's first rows; then only the rows after them are read.
    """
    acc = acc or metrics.MetricsAccumulator(fields)
    skip = acc.total_rows
    for batch in metrics.open_parquet(path).iter_batches(batch_size=10_000):
        if skip < batch.num_rows:
            acc.add_rows(batch.slice(skip).to_pylist())
        skip = max(skip - batch.num_rows, 0)
    return acc


def is_whole_year(acc, archived_at: str) -> int:
    """
    1 when an archive has requests in at least ten months and was captured at
    least 90 days after its year ended. Before that, requests from the last
    months have had too little time to close, so the year is not shown yet.
    """
    year = acc.modal_year()
    months = sum(y == year for y, _ in acc.month_counts)
    return int(months >= 10 and archived_at >= f"{year + 1}-04-01")
