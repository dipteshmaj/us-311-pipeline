"""
Recompute the paper's tables from the released verification files alone.

    python reproduce_tables.py [path/to/verification]

Prints the cohort medians with their 95% intervals, the column-mapping scores,
the schema-drift totals, the license groups and the discovery counts.
"""

from collections import Counter
import csv
import json
from pathlib import Path
import random
from statistics import mean, median
import sys

FILES = Path(sys.argv[1]) if len(sys.argv) > 1 else (
    Path(__file__).resolve().parents[1] / "verification"
)
METRICS = (
    "rows_archived", "requests_per_1k", "net_non_inquiry_per_1k", "pct_closed",
    "pct_closed_30d", "pct_closed_90d", "median_days_to_close",
    "p90_days_to_close", "pct_sla_ontime", "pct_geocoded", "pct_with_zip",
    "pct_digital_channel", "pct_with_photo", "distinct_categories",
    "cat_taxonomy_coverage",
)
ROW_LEVEL = ("comprehensive_active", "comprehensive_archived", "partial_subset")


def read(name: str) -> list:
    with open(FILES / name, encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def summary(vals: list) -> tuple:
    """Lower quartile, median, 95% interval of the median, upper quartile."""
    vals = sorted(vals)
    half = len(vals) // 2
    rng = random.Random(42)
    boot = sorted(
        median(rng.choices(vals, k=len(vals))) for _ in range(2000)
    )
    return (
        median(vals[:half]), median(vals), boot[50], boot[1950],
        median(vals[half + len(vals) % 2:]),
    )


def cohort() -> None:
    rows = read("screened_cohort_ledger.csv")
    public = [r for r in rows if r["publicly_replayable"] == "1"]
    print(f"Cohort: {len(rows)} cities, {len(public)} publicly downloadable")
    for key in METRICS:
        low, mid, lo95, hi95, high = summary(
            [float(r[key]) for r in rows if r[key]]
        )
        replay = [float(r[key]) for r in public if r[key]]
        print(
            f"  {key:24s} Q25 {low:,.1f}  median {mid:,.1f} "
            f"[{lo95:,.1f}, {hi95:,.1f}]  Q75 {high:,.1f}  | "
            f"downloadable {median(replay):,.1f} (n={len(replay)})"
        )


def column_mapping() -> None:
    gold = read("heldout_100_gold_layer1.csv")
    mappable = sum(r["gold_slot"] != "none" for r in gold)
    print(f"Column mapping on {len(gold)} labeled columns ({mappable} mappable)")
    for name, key in (
        ("our rules, before expansion", "frozen_pred"),
        ("Open311+CRM dictionary", "baseline_pred"),
        ("edit similarity >= 0.70", "edit_similarity_pred"),
        ("3-gram Jaccard >= 0.35", "trigram_pred"),
    ):
        found = [r for r in gold if r[key] != "none"]
        right = sum(r[key] == r["gold_slot"] for r in found)
        precision, recall = right / len(found), right / mappable
        print(
            f"  {name:28s} precision {100 * precision:.1f}  "
            f"recall {100 * recall:.1f}  "
            f"F1 {200 * precision * recall / (precision + recall):.1f}"
        )


def drift() -> None:
    rows = read("schema_drift_series.csv")
    changed = [int(r["changed_transitions"]) for r in rows]
    steps = [int(r["transitions"]) for r in rows]
    rates = [100 * a / b for a, b in zip(changed, steps)]
    print(
        f"Schema drift: {sum(c > 0 for c in changed)} of {len(rows)} series, "
        f"{sum(changed)} of {sum(steps)} transitions; per series "
        f"mean {mean(rates):.1f}%, median {median(rates):.1f}%"
    )


def discovery() -> None:
    places = read("all_883_places_50k_311.csv")
    have = [r for r in places if r["dataset_scope"] in ROW_LEVEL]
    voice = Counter(
        (r["voice_311_scope"] in ("city_general", "county_or_regional"), r in have)
        for r in places
    )
    print(
        f"Places with 50,000+ residents: {len(places)}; row-level datasets "
        f"{len(have)}; with a general voice line {voice[True, True]} of "
        f"{voice[True, True] + voice[True, False]} publish one"
    )
    tiers = json.loads(
        (FILES / "all_32k_portal_summary.json").read_text(encoding="utf-8")
    )
    print(f"All places by best channel: {tiers['places_by_tier']}")
    print("License groups:", dict(Counter(
        r["license_group"] or r["redistribution_status"]
        for r in read("source_license_matrix.csv")
    )))


if __name__ == "__main__":
    cohort()
    column_mapping()
    drift()
    discovery()
