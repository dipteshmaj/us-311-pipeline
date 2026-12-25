"""
One Parquet archive per calendar year.

Annual metrics need a file that holds exactly one year. Two publishing habits
break that: a year split across several tables (Los Angeles changed systems in
March 2025), and a single table that holds every year. This module joins the
first kind and splits the second kind by the year each request was created.
"""

from pathlib import Path

from . import metrics
from .metrics import pa, pq

BATCH_ROWS = 50_000
MIN_YEAR_ROWS = 25

# Years that need specific tables, named by a part of their address: either the
# publisher splits the year across several tables, or the table that covers it
# is not the one its label suggests.
YEAR_TABLES = {
    # Salesforce cases since March 2025, then the old system's requests.
    ("city_0644000", 2025): ("73a2-6ar5", "h73f-gn57"),
    # Closed requests are filed by closing year; open ones are separate.
    ("city_0666000", 2025): (
        "closed_2025_datasd", "closed_2026_datasd", "requests_open_datasd",
    ),
    ("city_4261000", 2025): ("5202679a-d243-402e-b82a-63189995a942",),
}


def tables_for_year(source_id: str, year: int, tables: list) -> list:
    """Tables to join for `(source_id, year)`, or [] to use the usual pick."""
    found = [
        next((t for t in tables if part in t["table_url"]), None)
        for part in YEAR_TABLES.get((source_id, year), ())
    ]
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
    parquet = pq.ParquetFile(str(path))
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


def write_year(parts: list, year: int, out_path) -> int:
    """
    Write the rows created in `year` from `parts` ([(path, fields), ...]) to
    one file, in the first part's column names. A request ID already seen in an
    earlier part is skipped. Returns the number of rows written.
    """
    plans, names = _column_plan(parts)
    schema = pa.schema([(name, pa.string()) for name in names])
    seen, written = set(), 0
    with pq.ParquetWriter(str(out_path), schema, compression="zstd") as writer:
        for idx, (path, plan, slots) in enumerate(plans):
            created, id_col = slots.get("created_at"), slots.get("request_id")
            read_years = _year_reader(created)
            for batch in pq.ParquetFile(str(path)).iter_batches(
                batch_size=BATCH_ROWS, columns=list(plan)
            ):
                keep = [y == year for y in read_years(
                    batch.column(created).to_pylist())]
                if len(plans) > 1 and id_col:
                    ids = batch.column(id_col).to_pylist()
                    if idx:
                        keep = [k and i not in seen for k, i in zip(keep, ids)]
                    seen.update(i for i, k in zip(ids, keep) if k and i)
                rows = batch.filter(pa.array(keep))
                cols = {plan[c]: rows.column(c) for c in plan}
                writer.write_table(pa.table({
                    n: cols.get(n, pa.nulls(rows.num_rows, pa.string()))
                    for n in names
                }, schema=schema))
                written += rows.num_rows
    return written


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
    parquet = pq.ParquetFile(str(path))
    names = parquet.schema_arrow.names
    hidden = metrics.contact_columns(names)
    drop = [c for c in names if c in hidden]
    if drop:
        keep = [c for c in names if c not in drop]
        tmp = Path(path).with_suffix(".tmp")
        schema = pa.schema([parquet.schema_arrow.field(c) for c in keep])
        with pq.ParquetWriter(str(tmp), schema, compression="zstd") as writer:
            for batch in parquet.iter_batches(
                batch_size=BATCH_ROWS, columns=keep
            ):
                writer.write_batch(batch.select(keep))
        tmp.replace(path)
    return drop


def accumulate(path, fields: list, batch_size: int = 10_000):
    """Recompute a MetricsAccumulator from one archived Parquet file."""
    acc = metrics.MetricsAccumulator(fields)
    for batch in pq.ParquetFile(str(path)).iter_batches(batch_size=batch_size):
        acc.add_rows(batch.to_pylist())
    return acc


def is_whole_year(acc, archived_at: str) -> int:
    """
    1 when an archive has requests in at least ten months and was captured
    after its year ended, so a December snapshot is never shown as final.
    """
    year = acc.modal_year()
    months = sum(y == year for y, _ in acc.month_counts)
    return int(months >= 10 and archived_at >= f"{year + 1}-01-01")
