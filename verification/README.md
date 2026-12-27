# Verification files for the US 311 paper

These files let anyone check the paper's numbers without our database. They are released under the MIT License.

```bash
python scripts/reproduce_tables.py verification
```

This prints the cohort medians with their intervals (both the 67-city and the downloadable 48-city columns), the column-mapping scores, the schema-drift totals, the license groups and the discovery counts.

To rebuild the 48-city column from the records themselves, install the `us311` command (see the main README) and fetch those cities from their own portals. This takes a few hours, and no account:

```bash
us311 fetch $(awk -F, '$7 == 1 {print $2}' verification/screened_cohort_ledger.csv) --year 2025 --format parquet --folder downloads
python scripts/replay_downloads.py verification/screened_cohort_ledger.csv downloads/*.parquet
```

Cities keep changing their data. On December 27, 2026, 41 of the 48 still listed exactly as many requests for 2025 as in the ledger, and only Cleveland, which had removed a quarter of them, differed by more than 1.1%. For the copies we archived, download those cities with all years as Parquet from <https://kripon.com/us> (free account).

The second command counts only 2025, needs no other data and takes under two minutes for all 48 cities. All medians but two come within 0.2 of the ledger's. The share of requests with photos cannot be rebuilt, because downloads leave photo links out. The share with a ZIP code comes out 0.9 points higher, because a download cannot show that a city's ZIP code column is empty.

**Restricted feeds.** We catalog 169 feeds and do not redistribute 50 of them, because of vendor hosting or copyright, terms that forbid reuse, or residents' contact details. All 50 appear in the same way in every file: `restricted`, with no name, identifier, address or reason. Saying which reason applies would point to the feeds that expose residents.

## Discovery
| File | What it holds |
|---|---|
| `all_883_places_50k_311.csv` | Every US place with at least 50,000 residents: website, voice 3-1-1, reporting portal and vendor, and the scope of any row-level dataset (145 places have one). A dataset published by the surrounding county counts for the county. |
| `all_32k_portal_summary.json` | All 32,330 places by the best 311 channel we found, plus website and crawl counts. |
| `clean_portal_tier_audit_n60.csv` | Hand check of 60 reporting portals (30 places with 100,000+ residents, 30 smaller), drawn from an earlier list of 2,571. The last column is the stricter reading. |
| `county_portal_audit_n20.csv` | Hand check of 20 county portals; one is not a reporting portal. |
| `all_32k_portal_precision_audit.csv` | Earlier hand check of 30 portals found by the national crawl in places under 100,000. |
| `nonhit_30place_audit.csv` | 30 places where the crawl found no dataset, checked by hand. |
| `seeclickfix_api_coverage.csv` | The 146 SeeClickFix places without a published dataset, and whether SeeClickFix's own API returned requests from the last 90 days. That API does not count as a published dataset. |
| `source_license_matrix.csv` | All 169 feeds: 119 open ones with their license group, then 50 restricted ones. |

## Columns, values and categories
| File | What it holds |
|---|---|
| `canonical_field_prevalence.csv` | How many of the 166 harvested jurisdictions have each of the 33 standard fields. |
| `schema_drift_series.csv` | The 21 multi-year series: tables, transitions, and the overlap of the worst consecutive pair. Tables added on December 26, 2026 (Denver, Louisville, Prince George's County) are left out. |
| `heldout_100_gold_layer1.csv` | 100 hand-labeled columns from 19 cities and counties added after the rules were written, with the prediction of our rules and three baselines. |
| `heldout_19cities_layer1_defs.csv` | All 590 columns of those 19 sources. Column names that no method maps are withheld for restricted feeds. |
| `lexical_baselines.json` | The 41-term synonym dictionary and the thresholds of the two similarity baselines. |
| `layer3_top_strings.csv` | The 30 most common status and intake-channel values and the class our rules give them. |
| `category_distribution.csv` | Rows in each of the 14 issue categories. |
| `request_clocks.csv` | Whether `created_at` is local time or UTC in the downloads of each place, by period, as told by the hours of its requests. `12-hour` means that the city leaves out AM and PM. Places that publish no times, or too few, are not listed. Made with `scripts/request_clocks.py` on December 27, 2026; not used in the paper. |
| `top50_tier1_layer4_audit.csv`, `heldout_layer4_audit.csv` | Two label checks made before the final rule revision: the 50 most common labels, and 50 rarer ones. `assigned_bucket` is the category at the time; `released_rules_bucket` is what the released rules give. |

## Comparison, sampling and downloads
| File | What it holds |
|---|---|
| `screened_cohort_ledger.csv` | The 67 cities compared for 2025, with every metric. 48 are downloadable. |
| `sla_definitions.csv` | How each city's on-time share is computed. |
| `sampling_sensitivity.csv` | Full-year values against the first 200,000 rows and against a monthly quota. |
| `spatial_id_audit_expanded.csv` | Share of coordinates inside the city boundary for six cities (up to 200,000 rows each). |
| `benchmark_10city_manifest.csv`, `export_benchmarks.csv` | The 10-city bundle and every export timing run. |
| `corpus_summary.json` | Totals for the archive, columns, status values and categories. |

`DATASHEET.md` documents the corpus following Gebru et al. (2021). `SHA256SUMS.txt` in the repository root lists checksums.
