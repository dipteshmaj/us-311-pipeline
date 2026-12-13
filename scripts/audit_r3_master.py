"""Reproduce the post-fix Round 3 master audit and cohort ledger for paper/311.

Run against the production SQLite databases (`us_311.db` and `us_data.db`):

    PYTHONPATH=backend python paper/311/scripts/audit_r3_master.py \
        --db311 backend/data/us_311.db --usdb backend/data/us_data.db \
        --out-json paper/311/verification/r3_311_master.json \
        --out-csv paper/311/verification/screened_cohort_ledger.csv
"""

import argparse
from collections import Counter
import csv
import json
import random
import sqlite3
import statistics
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT / "backend") not in sys.path:
    sys.path.insert(0, str(ROOT / "backend"))

# pylint: disable=wrong-import-position,import-error
from app.sources.three11 import canonical, queries  # noqa: E402


def _boot_ci(vals: list, n_boot: int = 2000, seed: int = 42):
    if not vals:
        return None
    rng = random.Random(seed)
    n = len(vals)
    meds = sorted(
        statistics.median(rng.choices(vals, k=n)) for _ in range(n_boot)
    )
    ordered = sorted(vals)
    q1 = statistics.median(ordered[: n // 2]) if n > 1 else ordered[0]
    q3 = statistics.median(ordered[(n + 1) // 2 :]) if n > 1 else ordered[0]
    return {
        "n": n,
        "q1": round(q1, 1),
        "med": round(statistics.median(vals), 1),
        "q3": round(q3, 1),
        "ci_lo": round(meds[int(0.025 * n_boot)], 1),
        "ci_hi": round(meds[int(0.975 * n_boot)], 1),
    }


def _reconcile_142(con: sqlite3.Connection, srcs: list) -> tuple:
    rec = Counter()
    served_rows = 0
    for src in srcs:
        flds = [
            r[0]
            for r in con.execute(
                "SELECT raw_name FROM schema_fields_311 WHERE source_id=?",
                (src["source_id"],),
            )
        ]
        rest = queries.is_redistribution_restricted(src, flds)
        is_ext = src["extract_status"] == "ok"
        is_place = bool(src["place_geoid"])
        if is_ext and is_place and not rest:
            rec["served_place"] += 1
            served_rows += src["rows_archived"] or 0
        elif is_ext and not is_place and not rest:
            rec["served_county"] += 1
        elif not is_ext and not rest:
            rec["unextracted_official"] += 1
        elif is_ext and is_place and rest:
            rec["restricted_extracted_place"] += 1
        elif is_ext and not is_place and rest:
            rec["restricted_extracted_county"] += 1
        else:
            rec["unextracted_restricted"] += 1
    return dict(rec), served_rows


def _schema_n140(con: sqlite3.Connection, srcs: list) -> dict:
    rows = con.execute(
        "SELECT f.source_id, f.table_key, f.raw_name, f.canonical_field "
        "FROM schema_fields_311 f "
        "JOIN sources_311 s ON s.source_id = f.source_id "
        "WHERE s.dataset_scope IN "
        "('comprehensive_active','comprehensive_archived','partial_subset')"
    ).fetchall()
    tot_j = len({r["source_id"] for r in rows})
    tot_t = len({(r["source_id"], r["table_key"]) for r in rows})
    non_oid = [r for r in rows if r["canonical_field"] != "gis_object_id"]
    mapped = [r for r in non_oid if r["canonical_field"] is not None]
    sel_keys = {
        (s["source_id"], s["table_key"])
        for s in srcs
        if s["extract_status"] == "ok"
    }
    sel_non_oid = [
        r for r in non_oid if (r["source_id"], r["table_key"]) in sel_keys
    ]
    sel_mapped = [r for r in sel_non_oid if r["canonical_field"] is not None]
    u_pairs = {
        (r["source_id"], canonical.normalize_token(r["raw_name"])): r[
            "canonical_field"
        ]
        for r in non_oid
    }
    u_mapped = sum(1 for v in u_pairs.values() if v is not None)
    return {
        "jurisdictions": tot_j,
        "tables": tot_t,
        "total_defs": len(rows),
        "non_oid_defs": len(non_oid),
        "non_oid_mapped": len(mapped),
        "non_oid_pct": round(100 * len(mapped) / len(non_oid), 1),
        "unique_pairs": len(u_pairs),
        "unique_mapped": u_mapped,
        "unique_pct": round(100 * u_mapped / len(u_pairs), 1),
        "sel_non_oid": len(sel_non_oid),
        "sel_mapped": len(sel_mapped),
        "sel_pct": round(100 * len(sel_mapped) / len(sel_non_oid), 1),
    }


def _build_ledger(con: sqlite3.Connection, srcs: list) -> list:
    pop_map = {
        r[0]: r[1]
        for r in con.execute(
            "SELECT place_geoid, population FROM u.acs5_place_2024 "
            "WHERE population IS NOT NULL"
        )
    }
    m_by_sid = {}
    for r in con.execute(
        "SELECT source_id, year, metric_key, value_num FROM city_metrics_311"
    ):
        m_by_sid.setdefault((r["source_id"], r["year"]), {})[
            r["metric_key"]
        ] = r["value_num"]

    ledger = []
    for src in srcs:
        if not src["place_geoid"] or src["extract_status"] != "ok":
            continue
        sid, yr = src["source_id"], src["arch_year"]
        # pylint: disable=protected-access
        smode = queries._sampling_mode(
            src["access_method"], src["rows_archived"], src["total_year_rows"]
        )
        mv = m_by_sid.get((sid, yr), {})
        mc = int(mv["months_covered"]) if mv.get("months_covered") else None
        tot_yr = src["total_year_rows"] or src["rows_archived"] or 0
        in_cohort = queries._is_benchmark_cohort(
            src["dataset_scope"],
            smode,
            yr,
            src["rows_archived"],
            tot_yr,
            mc,
            src["place_geoid"],
        )
        ledger.append({
            "source_id": sid,
            "place_geoid": src["place_geoid"],
            "jurisdiction": src["jurisdiction"],
            "state": src["state"],
            "population": pop_map.get(src["place_geoid"]),
            "dataset_scope": src["dataset_scope"],
            "year": yr,
            "sampling_mode": smode,
            "months_covered": mc,
            "rows_archived": src["rows_archived"],
            "total_year_rows": tot_yr,
            "in_screened_cohort": in_cohort,
            "requests_per_1k": mv.get("requests_per_1k"),
            "pct_closed": mv.get("pct_closed"),
            "pct_closed_30d": mv.get("pct_closed_30d"),
            "pct_closed_90d": mv.get("pct_closed_90d"),
            "median_days_to_close": mv.get("median_days_to_close"),
        })
    return ledger


def main() -> None:
    """Run master audit and write summary JSON + cohort inclusion ledger CSV."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db311", required=True)
    parser.add_argument("--usdb", required=True)
    parser.add_argument("--out-json", required=True)
    parser.add_argument("--out-csv", required=True)
    args = parser.parse_args()

    con = sqlite3.connect(args.db311)
    con.row_factory = sqlite3.Row
    con.execute("ATTACH DATABASE ? AS u", (args.usdb,))
    srcs = [
        dict(r)
        for r in con.execute(
            "SELECT s.*, a.table_key, a.year AS arch_year, a.rows_archived, "
            "a.total_year_rows, a.extract_status "
            "FROM sources_311 s "
            "LEFT JOIN archives_311 a ON a.source_id = s.source_id "
            "  AND a.extract_status = 'ok' "
            "WHERE s.dataset_scope IN "
            "('comprehensive_active','comprehensive_archived','partial_subset')"
        )
    ]
    rec, served_rows = _reconcile_142(con, srcs)
    schema = _schema_n140(con, srcs)
    ledger = _build_ledger(con, srcs)
    cohort = [r for r in ledger if r["in_screened_cohort"] == 1]
    summary = {
        "reconcile_142": rec,
        "served_94_rows": served_rows,
        "schema_n140": schema,
        "cohort_n": len(cohort),
        "requests_per_1k": _boot_ci(
            [r["requests_per_1k"] for r in cohort if r["requests_per_1k"] is not None]
        ),
        "pct_closed_30d": _boot_ci(
            [r["pct_closed_30d"] for r in cohort if r["pct_closed_30d"] is not None]
        ),
        "median_days_to_close": _boot_ci(
            [
                r["median_days_to_close"]
                for r in cohort
                if r["median_days_to_close"] is not None
            ]
        ),
    }
    Path(args.out_json).write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    with open(args.out_csv, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(ledger[0].keys()))
        writer.writeheader()
        writer.writerows(
            sorted(ledger, key=lambda r: (-r["in_screened_cohort"], r["source_id"]))
        )
    con.close()


if __name__ == "__main__":
    main()
