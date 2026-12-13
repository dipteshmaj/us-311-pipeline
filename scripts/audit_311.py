"""Reproduce paper/311 cohort summaries, same-pair drift, and taxonomy counts.

Run against either the committed summary CSV (`docs/01_311/data/`) or the live
SQLite archive (`us_311.db`):

    python paper/311/scripts/audit_311.py --csv docs/01_311/data/city_311_metrics_summary.csv
    python paper/311/scripts/audit_311.py --db backend/data/us_311.db
"""

import argparse
import csv
import sqlite3
import statistics

COHORT_METRICS = [
    "total_requests",
    "requests_per_1k",
    "net_non_inquiry_per_1k",
    "pct_closed",
    "pct_closed_30d",
    "pct_closed_90d",
    "median_days_to_close",
    "p90_days_to_close",
    "pct_sla_ontime",
    "pct_geocoded",
    "pct_with_zip",
    "pct_digital_channel",
    "pct_with_photo",
    "distinct_categories",
    "cat_taxonomy_coverage",
]


def _summarize_cohort(rows: list, label: str) -> None:
    print(f"\nCOHORT {label} (N={len(rows)}):")
    for mk in COHORT_METRICS:
        vals = sorted(
            float(r[mk]) for r in rows if r.get(mk) not in (None, "")
        )
        if not vals:
            continue
        q25 = vals[int(0.25 * (len(vals) - 1))]
        med = statistics.median(vals)
        q75 = vals[int(0.75 * (len(vals) - 1))]
        print(
            f"  {mk:24s} | n={len(vals):3d} | q25={q25:9.1f} | "
            f"med={med:9.1f} | q75={q75:9.1f} | max={vals[-1]:10.1f}"
        )


def audit_from_csv(path: str) -> None:
    """Reproduce Tables VI and VII directly from committed summary CSV."""
    with open(path, encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    total_reqs = sum(int(r["total_requests"]) for r in rows)
    total_proc = sum(int(r.get("rows_processed") or r["rows_archived"]) for r in rows)
    total_arch = sum(int(r["rows_archived"]) for r in rows)
    reqs_2025 = sum(int(r["total_requests"]) for r in rows if r["year"] == "2025")
    n_2025 = sum(1 for r in rows if r["year"] == "2025")
    print(
        f"TOTALS: jurisdictions={len(rows)}, period_rows={total_reqs}, "
        f"processed={total_proc} ({100*total_proc/total_reqs:.1f}%), "
        f"archived={total_arch} ({100*total_arch/total_reqs:.1f}%), "
        f"nominal_2025={reqs_2025} (n={n_2025})"
    )
    places = [r for r in rows if r["jurisdiction_type"] != "County"]
    comp_2025 = [
        r
        for r in places
        if r["dataset_scope"] == "comprehensive_active"
        and r["year"] == "2025"
        and int(r["total_requests"]) >= 500
    ]
    full_2025 = [r for r in comp_2025 if r["sampling_mode"] == "Full"]
    strict_2025 = [
        r for r in full_2025
        if r["source_id"] not in ("city_0666000", "city_4835000")
        and int(r.get("months_covered") or 0) >= 10
    ]
    _summarize_cohort(strict_2025, "Strict_ExtractComplete_10mo+_2025")
    _summarize_cohort(full_2025, "Full-Period-Only_2025_Comp_500+")
    _summarize_cohort(comp_2025, "All_Comp_2025_500+")
    _summarize_cohort(places, "Unrestricted_All_Places")


def audit_from_db(path: str) -> None:
    """Reproduce Table IV same-transition drift and Layer-4 4-count taxonomy."""
    conn = sqlite3.connect(path)
    tot_proc = conn.execute(
        "SELECT SUM(rows_archived) FROM archives_311 WHERE extract_status='ok'"
    ).fetchone()[0]
    cat_rows = conn.execute(
        "SELECT canonical_category, SUM(request_count), COUNT(*) "
        "FROM category_counts_311 GROUP BY canonical_category"
    ).fetchall()
    tot_usable = sum(r[1] for r in cat_rows)
    tot_other = sum(
        r[1] for r in cat_rows if r[0] in (None, "", "other", "other_unclassified")
    )
    tot_gen = sum(r[1] for r in cat_rows if r[0] == "general_inquiry")
    tot_14 = tot_usable - tot_other
    tot_13 = tot_14 - tot_gen
    print(
        f"TAXONOMY: processed={tot_proc}, usable_raw_cat={tot_usable}, "
        f"mapped_14={tot_14} ({100*tot_14/tot_usable:.2f}%), "
        f"mapped_13={tot_13} ({100*tot_13/tot_usable:.2f}%)"
    )

    tbls_by_src = {}
    for sid, tkey, tname in conn.execute(
        "SELECT source_id, table_key, table_name FROM source_tables_311 "
        "ORDER BY source_id, table_key"
    ):
        tag = f"{tname or ''} {tkey or ''}".lower()
        if any(w in tag for w in ("codebook", "dictionary", "metadata", "summary")):
            continue
        fields = conn.execute(
            "SELECT raw_name, canonical_field FROM schema_fields_311 "
            "WHERE source_id=? AND table_key=?",
            (sid, tkey),
        ).fetchall()
        if len(fields) < 4:
            continue
        raw_set = {f[0].lower() for f in fields if f[1] != "gis_object_id"}
        slot_set = {
            f[1] for f in fields if f[1] not in (None, "gis_object_id")
        }
        tbls_by_src.setdefault(sid, []).append((tkey, raw_set, slot_set))

    jnames = dict(
        conn.execute("SELECT source_id, jurisdiction || ', ' || state FROM sources_311")
    )
    print("\nSAME_TRANSITION_DRIFT:")
    for sid, tlist in sorted(tbls_by_src.items()):
        if len(tlist) < 2:
            continue
        worst = (2.0, 0.0, "", "", len(tlist))
        for idx in range(len(tlist) - 1):
            k1, r1, s1 = tlist[idx]
            k2, r2, s2 = tlist[idx + 1]
            rj = len(r1 & r2) / len(r1 | r2) if (r1 | r2) else 1.0
            sj = len(s1 & s2) / len(s1 | s2) if (s1 | s2) else 1.0
            if rj < worst[0]:
                worst = (rj, sj, k1, k2, len(tlist))
        if worst[0] < 1.0:
            rj, sj, k1, k2, cnt = worst
            print(
                f"  {jnames[sid]:22s} | n={cnt:2d} | rawJ={rj:.2f} -> "
                f"samePair_slotJ={sj:.2f} ({k1} -> {k2})"
            )
    conn.close()


def audit_nationwide_csvs(tiers_path: str, cities351_path: str) -> None:
    """Reproduce Tables I and II (all 32,330 Places & all 351 cities >=100k)."""
    if tiers_path:
        with open(tiers_path, encoding="utf-8") as fh:
            trows = list(csv.DictReader(fh))
        tot_inc = sum(int(r["incorporated_places"]) for r in trows)
        tot_ipop = sum(int(r["inc_population"]) for r in trows)
        tot_rinc = sum(int(r["row_inc"]) for r in trows)
        tot_ripop = sum(int(r["row_inc_population"]) for r in trows)
        tot_all = sum(int(r["all_places"]) for r in trows)
        tot_rall = sum(int(r["row_all"]) for r in trows)
        print(
            f"\nPOPULATION_TIERS: inc_places={tot_inc}, row_inc={tot_rinc} "
            f"({100*tot_rinc/tot_inc:.2f}%), inc_pop_cov={tot_ripop}/{tot_ipop} "
            f"({100*tot_ripop/tot_ipop:.1f}%) | all_places={tot_all}, "
            f"row_all={tot_rall} ({100*tot_rall/tot_all:.2f}%)"
        )
    if cities351_path:
        with open(cities351_path, encoding="utf-8") as fh:
            crows = list(csv.DictReader(fh))
        by_sc = {}
        for r in crows:
            sc = r["dataset_scope"]
            by_sc[sc] = by_sc.get(sc, 0) + 1
        with_portal = sum(1 for r in crows if r.get("portal_url"))
        print(
            f"ALL_351_100K: total={len(crows)}, with_portal={with_portal}, "
            f"scopes={by_sc}"
        )


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", default="")
    parser.add_argument("--db", default="")
    parser.add_argument("--tiers", default="")
    parser.add_argument("--cities351", default="")
    args = parser.parse_args()
    if args.csv:
        audit_from_csv(args.csv)
    if args.tiers or args.cities351:
        audit_nationwide_csvs(args.tiers, args.cities351)
    if args.db:
        audit_from_db(args.db)
    if not any((args.csv, args.db, args.tiers, args.cities351)):
        audit_from_csv("docs/01_311/data/city_311_metrics_summary.csv")
        audit_nationwide_csvs(
            "docs/01_311/data/population_tiers_311.csv",
            "docs/01_311/data/all_351_cities_100k_311.csv",
        )


if __name__ == "__main__":
    main()
