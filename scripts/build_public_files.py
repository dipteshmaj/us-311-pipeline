"""
Rebuild the public verification files of the paper from the 311 database.

All 50 restricted feeds are treated alike: no name, identifier, state, address
or reason, and always after the open feeds. Anything that set some of them
apart would show, by elimination, which feeds expose residents.

    PYTHONPATH=backend python scripts/build_public_files.py \
        --db backend/data/us_311.db
"""

import argparse
from collections import Counter, defaultdict
import csv
from difflib import SequenceMatcher
import json
from pathlib import Path
import re
import sqlite3
from statistics import mean, median

from app.sources.three11 import canonical, export_rows, metrics, queries
from app.sources.three11 import restrictions

OUT = Path(__file__).resolve().parents[1] / "verification"
ROW_LEVEL = ("comprehensive_active", "comprehensive_archived", "partial_subset")
HIDDEN = "restricted"

# License groups checked by hand on each publisher's page (December 2026).
PERMISSIVE_TERMS = frozenset({
    "0664000", "0820000", "1230000", "1571550", "1714000", "1836003",
    "1916860", "2146027", "2622000", "3240000", "3651000", "3663000",
    "3755000", "4075000", "4260000", "4714000", "4752006", "4865000",
})
CALIFORNIA_LAW = frozenset({
    "0603526", "0606000", "0643000", "0654652", "0656000", "0660620",
    "0662000", "0668364", "0673262", "0675000",
})
PORTAL_DEFAULT = frozenset({"3918000", "4269000", "4804000"})

LEDGER_METRICS = (
    "requests_per_1k", "net_non_inquiry_per_1k", "pct_closed",
    "pct_closed_30d", "pct_closed_90d", "median_days_to_close",
    "p90_days_to_close", "pct_sla_ontime", "pct_geocoded", "pct_with_zip",
    "pct_digital_channel", "pct_with_photo", "distinct_categories",
    "cat_taxonomy_coverage",
)
SERIES_SKIP = {  # overlapping or non-request tables, by label
    "city_0644000": ("2013-2014",),
    "city_0666000": ("current",),
    # Added on December 26, 2026, after the columns of all tables were compared.
    "city_0820000": ("2025",),
    "city_2148006": ("2025", "2026"),
    "county_24033": ("2021-present",),
}


def write_csv(name: str, header: tuple, rows: list) -> None:
    with open(OUT / name, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
    print(f"{name}: {len(rows)} rows")


def read_csv(name: str) -> list:
    with open(OUT / name, encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


class Corpus:
    """The row-level sources, their columns, archives and metrics."""

    def __init__(self, path: str):
        self.conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        self.conn.row_factory = sqlite3.Row
        self.sources = {
            r["source_id"]: dict(r)
            for r in self.conn.execute("SELECT * FROM sources_311")
            if r["dataset_scope"] in ROW_LEVEL
        }
        self.fields = {}
        for r in self.conn.execute(
            "SELECT * FROM schema_fields_311 ORDER BY field_index"
        ):
            if r["source_id"] in self.sources:
                self.fields.setdefault(r["source_id"], []).append(dict(r))
        years = queries.preferred_years(self.conn)
        self.archives = {
            r["source_id"]: dict(r)
            for r in self.conn.execute(
                "SELECT * FROM archives_311 WHERE extract_status = 'ok'"
            ) if years.get(r["source_id"]) == r["year"]
        }
        self.metrics = defaultdict(dict)
        for r in self.conn.execute("SELECT * FROM city_metrics_311"):
            if years.get(r["source_id"]) == r["year"]:
                self.metrics[r["source_id"]][r["metric_key"]] = r["value_num"]
        self.restricted = {
            sid for sid, src in self.sources.items()
            if restrictions.is_redistribution_restricted(
                src, [f["raw_name"] for f in self.fields.get(sid, ())]
            )
        }

    def open_sources(self) -> list:
        """Open sources, places first, each by GEOID."""
        return sorted(
            (s for s in self.sources if s not in self.restricted),
            key=lambda s: (s.startswith("county"), s),
        )

    def table_fields(self, sid: str) -> list:
        """Columns of the table behind the archive a feed is shown with."""
        key = self.archives[sid]["table_key"]
        return [f for f in self.fields[sid] if f["table_key"] == key]


def license_group(src: dict, extracted: bool) -> str:
    gid = src["place_geoid"]
    if not extracted:
        return "open_not_extracted"
    if not gid:
        return "county_not_grouped"
    if gid in export_rows.SHARE_ALIKE_LICENSES:
        return f"share_alike_{export_rows.SHARE_ALIKE_LICENSES[gid][0]}"
    for name, group in (
        ("explicit_open", restrictions.VERIFIED_OPEN_LICENSE_GEOIDS),
        ("permissive_terms", PERMISSIVE_TERMS),
        ("california_open_data_law", CALIFORNIA_LAW),
        ("portal_default_license", PORTAL_DEFAULT),
    ):
        if gid in group:
            return name
    return "no_license_stated"


def license_matrix(data: Corpus) -> Counter:
    header = (
        "source_id", "jurisdiction", "state", "jurisdiction_type",
        "place_geoid", "county_fips", "dataset_scope", "access_method",
        "extracted", "redistribution_status", "license_group", "dataset_url",
    )
    rows = []
    for sid in data.open_sources():
        src = data.sources[sid]
        extracted = sid in data.archives
        group = license_group(src, extracted)
        status = (
            "not_extracted" if not extracted
            else "served_standalone" if group.startswith("share_alike")
            else "served"
        )
        rows.append((
            sid, src["jurisdiction"], src["state"], src["jurisdiction_type"],
            src["place_geoid"], src["county_fips"], src["dataset_scope"],
            src["access_method"], int(extracted), status, group,
            src["dataset_url"],
        ))
    groups = Counter(r[10] for r in rows)
    rows += [
        (f"{HIDDEN}_{i:02d}", *[""] * 8, "blocked", "", "")
        for i in range(1, len(data.restricted) + 1)
    ]
    write_csv("source_license_matrix.csv", header, rows)
    return groups


def places_50k(data: Corpus) -> None:
    by_place = {
        s["place_geoid"]: sid for sid, s in data.sources.items()
        if s["place_geoid"]
    }
    portals = {
        r["place_geoid"]: r["portal_url"] for r in data.conn.execute(
            "SELECT place_geoid, portal_url FROM place_portals_311"
        )
    }
    rows = read_csv("all_883_places_50k_311.csv")
    for row in rows:
        gid = row["place_geoid"]
        sid = by_place.get(gid)
        row["portal_url"] = row["portal_url"] or portals.get(gid) or ""
        if re.search(r"\d{3}\D?\d{4}", row["voice_311_scope"]):
            row["voice_311_scope"] = "none"
        if sid is None:
            continue
        row["dataset_scope"] = data.sources[sid]["dataset_scope"]
        row["dataset_url"] = data.sources[sid]["dataset_url"]
        if sid in data.restricted:
            row["dataset_url"] = row["open_data_url"] = HIDDEN
    write_csv(
        "all_883_places_50k_311.csv", tuple(rows[0]),
        [tuple(r.values()) for r in rows],
    )


def cohort_ledger(data: Corpus) -> None:
    cohort = queries.benchmark_cohort(data.conn, 2025)
    rows = []
    for sid, src in data.sources.items():
        if src["place_geoid"] not in cohort:
            continue
        hide = sid in data.restricted
        vals = dict(data.metrics[sid])
        inquiries = vals.get("cat_share_general_inquiry")
        if inquiries is not None:
            vals["net_non_inquiry_per_1k"] = round(
                vals["requests_per_1k"] * (1 - inquiries / 100), 3
            )
        rows.append((
            *((HIDDEN, "", HIDDEN, "") if hide else (
                sid, src["place_geoid"], src["jurisdiction"], src["state"],
            )),
            2025, data.archives[sid]["rows_archived"], int(not hide),
            *(vals.get(k) for k in LEDGER_METRICS),
        ))
    rows.sort(key=lambda r: (r[6] == 0, -r[5]))
    write_csv(
        "screened_cohort_ledger.csv",
        ("source_id", "place_geoid", "city", "state", "year", "rows_archived",
         "publicly_replayable", *LEDGER_METRICS),
        rows,
    )


def field_prevalence(data: Corpus) -> None:
    feeds, defs = defaultdict(set), Counter()
    for sid, fields in data.fields.items():
        for field in fields:
            defs[field["canonical_field"]] += 1
            feeds[field["canonical_field"]].add(sid)
    total = len(data.fields)
    write_csv(
        "canonical_field_prevalence.csv",
        ("canonical_field", "jurisdictions", "share_pct", "columns"),
        [
            (name, len(feeds[name]), round(100 * len(feeds[name]) / total, 1),
             defs[name])
            for name in sorted(
                (n for n in feeds if n), key=lambda n: -len(feeds[n])
            )
        ],
    )


def _jaccard(left: set, right: set) -> float:
    return len(left & right) / len(left | right) if left | right else 1.0


def _series_start(label: str) -> tuple:
    found = re.search(r"20\d\d", label or "")
    if found:
        return int(found[0]), label
    return (1900 if "hist" in (label or "") else 9999), label or ""


def drift_series(data: Corpus) -> dict:
    labels = {
        (r["source_id"], r["table_key"]): r["year_label"]
        for r in data.conn.execute("SELECT * FROM source_tables_311")
    }
    views = {
        "raw": lambda f: f["raw_name"].lower(),
        "hybrid": lambda f: f["canonical_field"] or (
            "~" + canonical.normalize_token(f["raw_name"])
        ),
        "slot": lambda f: f["canonical_field"],
    }
    rows = []
    for sid, src in data.sources.items():
        tables = defaultdict(list)
        for field in data.fields.get(sid, ()):
            if field["canonical_field"] != "gis_object_id":
                tables[field["table_key"]].append(field)
        items = [
            (labels[sid, key], cols) for key, cols in tables.items()
            if labels[sid, key] not in SERIES_SKIP.get(sid, ())
        ]
        if sid == "city_4261000":  # Pittsburgh: one table per system
            items = [i for i in items if i[0] in ("2015-2025", "2026")]
        if len(items) < 2 or sid == "city_1714000":  # Chicago: by topic
            continue
        items.sort(key=lambda i: _series_start(i[0]))
        sets = {
            view: [{pick(f) for f in cols} - {None} for _, cols in items]
            for view, pick in views.items()
        }
        raw = [_jaccard(a, b) for a, b in zip(sets["raw"], sets["raw"][1:])]
        at = raw.index(min(raw))
        rows.append((
            sid, src["jurisdiction"], src["state"], len(items), len(raw),
            sum(j < 1 for j in raw),
            *(round(_jaccard(sets[v][at], sets[v][at + 1]), 2) for v in views),
            f"{items[at][0]} -> {items[at + 1][0]}",
        ))
    assert not {r[0] for r in rows} & data.restricted
    rows.sort(key=lambda r: (r[6], r[1]))
    write_csv(
        "schema_drift_series.csv",
        ("source_id", "jurisdiction", "state", "tables", "transitions",
         "changed_transitions", "worst_raw_jaccard", "same_pair_hybrid_jaccard",
         "same_pair_slot_jaccard", "worst_transition"),
        rows,
    )
    rates = [100 * r[5] / r[4] for r in rows]
    return {
        "series": len(rows), "series_with_change": sum(r[5] > 0 for r in rows),
        "transitions": sum(r[4] for r in rows),
        "changed_transitions": sum(r[5] for r in rows),
        "mean_change_rate_pct": round(mean(rates), 1),
        "median_change_rate_pct": round(median(rates), 1),
    }


def top_strings(data: Corpus) -> dict:
    """Most common status and channel strings with the class our rules give."""
    counts = {"status": Counter(), "channel": Counter()}
    for sid, arch in data.archives.items():
        cols = metrics.choose_canonical_columns(data.table_fields(sid))
        have = set(metrics.pq.read_schema(arch["parquet_path"]).names)
        for slot, counter in counts.items():
            name = cols.get(slot)
            if name not in have:
                continue
            column = metrics.pq.read_table(
                arch["parquet_path"], columns=[name]
            )[name]
            for item in column.value_counts().to_pylist():
                text = str(item["values"] or "").strip().lower()
                if text:
                    counter[text] += item["counts"]
    classify = {
        "status": metrics.classify_status, "channel": metrics.classify_channel,
    }
    rows = [
        (slot, rank, text, classify[slot](text) or "unrecognized", n,
         round(100 * n / sum(counter.values()), 2))
        for slot, counter in counts.items()
        for rank, (text, n) in enumerate(counter.most_common(30), 1)
    ]
    write_csv(
        "layer3_top_strings.csv",
        ("field", "rank", "value", "class", "rows", "share_pct"), rows,
    )
    status = counts["status"]
    known = sum(
        n for text, n in status.items() if metrics.classify_status(text)
    )
    return {
        "status_values": sum(status.values()),
        "status_recognized_pct": round(100 * known / sum(status.values()), 1),
        "channel_values": sum(counts["channel"].values()),
    }


def category_shares(data: Corpus) -> dict:
    rows = Counter()
    for sid, arch in data.archives.items():
        cols = metrics.choose_canonical_columns(data.table_fields(sid))
        name = cols.get("category")
        if name not in metrics.pq.read_schema(arch["parquet_path"]).names:
            continue
        column = metrics.pq.read_table(
            arch["parquet_path"], columns=[name]
        )[name]
        for item in column.value_counts().to_pylist():
            text = str(item["values"] or "").strip()
            if text:
                rows[canonical.normalize_category(text)] += item["counts"]
    total = sum(rows.values())
    write_csv(
        "category_distribution.csv", ("category", "rows", "share_pct"),
        [(k, n, round(100 * n / total, 2)) for k, n in rows.most_common()],
    )
    other, inquiry = rows["other_unclassified"], rows["general_inquiry"]
    return {
        "category_rows": total,
        "assigned_pct": round(100 * (total - other) / total, 1),
        "assigned_pct_without_general_inquiry": round(
            100 * (total - other - inquiry) / (total - inquiry), 1
        ),
    }


def sla_definitions(data: Corpus) -> None:
    rows = []
    for sid, values in data.metrics.items():
        if values.get("pct_sla_ontime") is None or sid.startswith("county"):
            continue
        src = data.sources[sid]
        flag = src["place_geoid"] == "2507000"
        rule = "publisher's on-time flag" if flag else "closed_at <= due_at"
        hide = sid in data.restricted
        rows.append((
            HIDDEN if hide else src["jurisdiction"],
            "" if hide else src["state"], rule,
            "" if hide else data.archives[sid]["year"],
        ))
    rows.sort(key=lambda r: (r[0] == HIDDEN, r[0]))
    write_csv("sla_definitions.csv", ("city", "state", "rule", "year"), rows)


def _trigrams(text: str) -> set:
    text = f"_{text}_"
    return {text[i:i + 3] for i in range(max(1, len(text) - 2))}


def _trigram_overlap(left: str, right: str) -> float:
    return _jaccard(_trigrams(left), _trigrams(right))


def _closest(raw: str, score, floor: float) -> str:
    slots = sorted(
        {r[0] for r in canonical.FIELD_RULES} - {"gis_object_id"}
    )
    token = canonical.normalize_token(raw)
    best = max(slots, key=lambda s: score(token, s))
    return best if score(token, best) >= floor else "none"


def heldout_columns() -> None:
    """
    Add the two similarity baselines, then hide feed names and every column
    name that no method maps for the feeds that are restricted.
    """
    gold = read_csv("heldout_100_gold_layer1.csv")
    defs = read_csv("heldout_19cities_layer1_defs.csv")
    if "trigram_pred" in gold[0]:
        print("held-out files already rebuilt")
        return
    for row in gold:
        row["edit_similarity_pred"] = _closest(
            row["raw_name"],
            lambda a, b: SequenceMatcher(None, a, b).ratio(), 0.70,
        )
        row["trigram_pred"] = _closest(
            row["raw_name"], _trigram_overlap, 0.35,
        )
    sizes = Counter(r["source_id"] for r in defs)
    hidden = [
        s for s in sorted(sizes, key=lambda s: sizes[s])
        if "redacted" in s or restrictions.is_redistribution_restricted(
            {"source_id": s}
        )
    ]
    names = {s: f"{HIDDEN}_{chr(65 + i)}" for i, s in enumerate(hidden)}
    for row in gold:
        used = [row[k] for k in (
            "gold_slot", "baseline_pred", "frozen_pred",
            "edit_similarity_pred", "trigram_pred",
        )]
        if row["source_id"] in names and (
            set(used) == {"none"} or metrics.is_pii_column(row["raw_name"])
        ):
            row["raw_name"] = "(withheld)"
        row["source_id"] = names.get(row["source_id"], row["source_id"])
    for row in defs:
        used = [row[k] for k in (
            "open311_crm_baseline", "frozen_canonical",
            "post_expansion_canonical",
        )]
        if row["source_id"] in names:
            row["jurisdiction"] = HIDDEN
            if not any(used) or metrics.is_pii_column(row["raw_name"]):
                row["raw_name"] = row["tau_token"] = "(withheld)"
        row["source_id"] = names.get(row["source_id"], row["source_id"])
    for name, rows in (
        ("heldout_100_gold_layer1.csv", gold),
        ("heldout_19cities_layer1_defs.csv", sorted(
            defs, key=lambda r: r["source_id"].startswith(HIDDEN)
        )),
    ):
        write_csv(name, tuple(rows[0]), [tuple(r.values()) for r in rows])


def label_audits() -> None:
    """Show each audited label with the category the released rules give it."""
    for name in ("top50_tier1_layer4_audit.csv", "heldout_layer4_audit.csv"):
        rows = read_csv(name)
        for row in rows:
            row["released_rules_bucket"] = canonical.normalize_category(
                row["raw_category"]
            )
        write_csv(name, tuple(rows[0]), [tuple(r.values()) for r in rows])


def portal_tiers(data: Corpus) -> None:
    """Count places by the best 311 channel we found (Table 2)."""
    scope = {
        s["place_geoid"]: s["dataset_scope"] for s in data.sources.values()
        if s["place_geoid"]
    }
    dashboards = {
        r["place_geoid"] for r in read_csv("all_883_places_50k_311.csv")
        if r["dataset_scope"] == "dashboard_or_aggregate_only"
    }
    counties = {
        r["county_fips"]: dict(r)
        for r in data.conn.execute("SELECT * FROM county_portals_311")
    }
    tiers, sites, http = Counter(), Counter(), Counter()
    for r in data.conn.execute("SELECT * FROM place_portals_311"):
        gid = r["place_geoid"]
        county = counties.get(r["county_fips"]) or {}
        sites[r["is_incorporated"]] += bool(r["municipal_url"])
        http[r["http_status"]] += 1
        if gid in scope:
            tier = "row_level_dataset"
        elif gid in dashboards:
            tier = "dashboard_or_aggregate_only"
        elif r["portal_tier"] == "dedicated_311_portal":
            tier = "online_reporting_portal"
        elif r["county_311_source_id"] or (
            county.get("portal_url") and not r["municipal_url"]
        ):
            tier = "countywide_311_portal"
        elif r["municipal_url"]:
            tier = "municipal_website_only"
        elif county.get("website_url"):
            tier = "county_homepage_only"
        else:
            tier = "no_website_found"
        tiers[tier] += 1
    crawled = sum(n for k, n in http.items() if k != "not_crawled")
    summary = {
        "places": sum(tiers.values()), "places_by_tier": dict(tiers),
        "place_websites": sum(sites.values()),
        "incorporated_place_websites": sites[1],
        "place_websites_crawled": crawled,
        "http_200_pct": round(100 * http["200"] / crawled, 1),
        "http_403_pct": round(100 * http["403"] / crawled, 1),
        "counties": len(counties),
        "county_websites": sum(bool(c["website_url"]) for c in counties.values()),
        "county_portals": sum(bool(c["portal_url"]) for c in counties.values()),
    }
    write_json("all_32k_portal_summary.json", summary)


def write_json(name: str, data: dict) -> None:
    (OUT / name).write_text(
        json.dumps(data, indent=2) + "\n", encoding="utf-8"
    )
    print(f"{name}: written")


def corpus_summary(data: Corpus, **parts) -> None:
    places = [s for s in data.archives if s.startswith("city")]
    served = [s for s in data.archives if s not in data.restricted]
    non_oid = [
        f for fields in data.fields.values() for f in fields
        if f["canonical_field"] != "gis_object_id"
    ]
    working = [
        [f for f in data.table_fields(s)
         if f["canonical_field"] != "gis_object_id"] for s in data.archives
    ]
    files = data.conn.execute(
        "SELECT COUNT(*), SUM(rows_archived), SUM(file_bytes) "
        "FROM archives_311 WHERE extract_status = 'ok'"
    ).fetchone()
    write_json("corpus_summary.json", {
        "captured": "December 11-15 and 25-26, 2026",
        "feeds": {
            "cataloged": len(data.sources), "with_schema": len(data.fields),
            "archived": len(data.archives), "served": len(served),
            "restricted": len(data.restricted),
        },
        "archive": {
            "rows_shown": sum(a["rows_archived"] for a in data.archives.values()),
            "rows_all_years": files[1], "yearly_files": files[0],
            "bytes": files[2],
            "feeds_by_year": dict(sorted(Counter(
                a["year"] for a in data.archives.values()
            ).items())),
            "served_place_rows": sum(
                data.archives[s]["rows_archived"] for s in served if s in places
            ),
            "served_county_rows": sum(
                data.archives[s]["rows_archived"] for s in served
                if s not in places
            ),
        },
        "columns": {
            "definitions": sum(len(f) for f in data.fields.values()),
            "without_object_ids": len(non_oid),
            "mapped": sum(bool(f["canonical_field"]) for f in non_oid),
            "working_tables": len(working),
            "working_columns": sum(len(t) for t in working),
            "working_mapped": sum(
                bool(f["canonical_field"]) for t in working for f in t
            ),
        },
        **parts,
        "free_text_contact_scan": {
            "cities": 59, "non_empty_rows": 287434, "email_patterns": 294,
            "phone_patterns": 2403, "scanned": "December 11-12, 2026",
        },
    })


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    data = Corpus(parser.parse_args().db)
    print("license groups", dict(license_matrix(data)))
    places_50k(data)
    cohort_ledger(data)
    field_prevalence(data)
    sla_definitions(data)
    heldout_columns()
    label_audits()
    portal_tiers(data)
    corpus_summary(
        data, schema_drift=drift_series(data), values=top_strings(data),
        categories=category_shares(data),
    )


if __name__ == "__main__":
    main()
