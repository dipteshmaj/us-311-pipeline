"""
Rebuild the cohort medians from the cities' requests.

Fetch the 48 open cohort cities for 2025 as Parquet with the `us311` command, or
download them with all years from https://kripon.com/us, put the files in one
folder and run:

    python scripts/replay_downloads.py verification/screened_cohort_ledger.csv downloads/*.parquet

The script recomputes each city's 2025 metrics from 13 of the 26 downloaded
columns and prints their medians next to those of the released ledger, which
supplies only each city's population. Three small differences are expected:

* Photo links are never exported, so the photo share cannot be rebuilt.
* The ledger counts a city as 0% when its feed has a coordinate or ZIP code
  column without one valid value. A download cannot show that such a column
  exists, so the script leaves the city out of that median.
* Sensitive rows carry a date without a time, which can move a request that
  closed on its due date from late to on time.
"""

import array
from collections import Counter
import csv
import re
from statistics import median
import sys

import pyarrow.parquet as pq

YEAR = 2025
COLUMNS = (
    "place_geoid", "dataset_year", "created_at", "closed_at", "due_at",
    "days_to_close", "canonical_status", "canonical_category", "category",
    "canonical_channel", "sla_ontime", "zip_code", "latitude",
)
ON_TIME = re.compile(r"^(on\s*time|yes|true|1|met|within|y)$", re.I)


class City:
    """Running counts for one city."""

    def __init__(self):
        self.count = Counter()
        self.days = array.array("d")
        self.categories = Counter()
        self.labels = set()

    def add(self, row: dict) -> None:
        count = self.count
        count["rows"] += 1
        count["dated"] += row["created_at"] is not None
        count["placed"] += row["latitude"] is not None
        count["zip"] += row["zip_code"] is not None
        if row["days_to_close"] is not None:
            self.days.append(row["days_to_close"])
        if row["canonical_status"]:
            count["status"] += 1
            count["closed"] += row["canonical_status"] == "closed"
        if row["canonical_channel"] in ("digital", "phone"):
            count["resident"] += 1
            count["digital"] += row["canonical_channel"] == "digital"
        if row["category"]:
            self.labels.add(row["category"])
        if row["canonical_category"]:
            self.categories[row["canonical_category"]] += 1
        if row["sla_ontime"]:
            count["target"] += 1
            count["on_time"] += bool(ON_TIME.match(row["sla_ontime"]))
        elif row["due_at"] and row["closed_at"]:
            count["target"] += 1
            count["on_time"] += row["closed_at"] <= row["due_at"]

    def metrics(self, population: float) -> dict:
        count, rows = self.count, self.count["rows"]
        out = {
            "rows_archived": rows,
            "requests_per_1k": 1000 * rows / population,
        }
        days = sorted(self.days)
        if count["status"] >= max(10, rows * 0.5):
            out["pct_closed"] = 100 * count["closed"] / count["status"]
        if len(days) >= 10:
            out["median_days_to_close"] = median(days)
            out["p90_days_to_close"] = days[int(len(days) * 0.9)]
            for limit in (30, 90):
                out[f"pct_closed_{limit}d"] = (
                    100 * sum(d <= limit for d in days) / count["dated"]
                )
        for key, part, whole, least in (
            ("pct_geocoded", "placed", "rows", 1),
            ("pct_with_zip", "zip", "rows", 1),
            ("pct_digital_channel", "digital", "resident", 10),
            ("pct_sla_ontime", "on_time", "target", 10),
        ):
            if count[whole] >= least and (count[part] or whole != "rows"):
                out[key] = 100 * count[part] / count[whole]
        total = sum(self.categories.values())
        if total:
            other = self.categories["other_unclassified"]
            inquiries = self.categories["general_inquiry"] / total
            out["cat_taxonomy_coverage"] = 100 * (total - other) / total
            out["distinct_categories"] = len(self.labels)
            out["net_non_inquiry_per_1k"] = (
                out["requests_per_1k"] * (1 - inquiries)
            )
        return out


def read_cities(paths: list) -> dict:
    cities = {}
    for path in paths:
        for batch in pq.ParquetFile(path).iter_batches(columns=list(COLUMNS)):
            for row in batch.to_pylist():
                if int(row["dataset_year"]) == YEAR:
                    cities.setdefault(row["place_geoid"], City()).add(row)
    return cities


def main() -> None:
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    with open(sys.argv[1], encoding="utf-8") as handle:
        ledger = {
            r["place_geoid"]: r for r in csv.DictReader(handle)
            if r["publicly_replayable"] == "1"
        }
    found = {
        gid: city for gid, city in read_cities(sys.argv[2:]).items()
        if gid in ledger
    }
    print(f"{len(found)} of {len(ledger)} downloadable cohort cities")
    rebuilt = {
        gid: city.metrics(
            1000 * float(ledger[gid]["rows_archived"])
            / float(ledger[gid]["requests_per_1k"])
        ) for gid, city in found.items()
    }
    for key in next(iter(ledger.values())):
        mine = [m[key] for m in rebuilt.values() if key in m]
        theirs = [float(ledger[g][key]) for g in found if ledger[g][key]
                  and key not in ("place_geoid", "year", "publicly_replayable")
                  and key in {k for m in rebuilt.values() for k in m}]
        if mine and theirs:
            print(
                f"  {key:24s} downloads {median(mine):,.2f} (n={len(mine)})"
                f"  ledger {median(theirs):,.2f} (n={len(theirs)})"
            )


if __name__ == "__main__":
    main()
