# Verification Package — US 311 Open-Data Standardization

All files in this directory are released under the MIT License (`LICENSE`) in `https://github.com/dipteshmaj/us-311-pipeline` so every table, audit metric, and sensitivity result in the paper can be independently verified from the pinned release commit without private or on-request artifacts. Identifying names, GEOIDs, and URLs for the four PII-exposing municipal feeds are redacted (`city_pii_redacted_1..4`) across all files.

## Contents (17 CSV/JSON Audit Files + Datasheet)
- `DATASHEET.md`: Gebru et al. (2021) Datasheet for Datasets documenting provenance tiers, direct-contact PII column removal, 26-column export sanitization, sensitive-category coordinate coarsening and `request_id` blanking, uniform 40-place restricted metadata scrubbing, standalone Share-Alike isolation, and takedown policy.
- `source_license_matrix.csv`: Per-source upstream API and live Terms-of-Use / DCAT-US license audit across all 109 Tier-(i) portals (with exact `terms_evidence_url` citations; partitions the 89 served places [85 non-share-alike + 4 standalone share-alike] and documents the 5 newly restricted ToU feeds).
- `screened_cohort_ledger.csv`: Complete 128-place uncapped cohort ledger computed with exact `array('d')` quantiles (`RESERVOIR_LIMIT = None`; reproduces Table 7 across Screened $N=60$, Replay-42, All25, and All128).
- `benchmark_10city_manifest.csv`: Exact 10-city uncapped 2025 row manifest (2,781,198 rows) for Table 10 server-side streaming benchmarks.
- `clean_portal_tier_audit_n60.csv`: Direct stratified precision audit (`seed=42`, $n=30$ $\ge 100\text{k}$ + $n=30$ $<100\text{k}$) of the cleaned 2,571-place `dedicated_311_portal` tier.
- `all_32k_portal_precision_audit.csv` & `all_32k_portal_summary.json`: Nationwide 32,330-place discovery crawl summary and HTTP failure accounting.
- `heldout_100_gold_layer1.csv` & `heldout_19cities_layer1_defs.csv`: Pre-expansion $n=100$ gold-labeled Layer-1 sample and all 590 non-OID definitions across the 19 second-wave jurisdictions (reproduces all unified-denominator lexical baselines and version-paired 78/81, 79/81, 88/88 end-to-end selection audits).
- `baselines_and_sla_specs.json`: Exact 41-term Open311+CRM synonym dictionary, post-expansion aliases, and per-city SLA specifications across all 14 SLA-reporting places.
- `top50_tier1_layer4_audit.csv` & `heldout_layer4_audit.csv`: Tier-(i) Top-50 in-sample audit (43/50 mapped, 43/43 exact) and stratified 50-label long-tail audit (`seed=42`, ranks 51–9,132).
- `nonhit_30place_audit.csv`: Stratified simple random sample (`seed=42`, 10/stratum across 50k–99k, 25k–49k, 10k–24k) Socrata/ArcGIS non-hit sanity check.
- `spatial_id_audit_expanded.csv`: Unbuffered point-in-polygon jurisdictional containment audit across 6 major cities.
- `sensitivity_table9.csv`: Server-side full-year vs. `Strat-12m` and `Prefix` sensitivity audit across NYC, Chicago, Austin, and Baltimore.
- `audit_summary_verified.json`, `r3_311_master.json`, & `r6_comprehensive_audit.json`: Machine-readable corpus, status/channel, category-taxonomy, and PII-regex audit ledgers.

## Quick Verification
```bash
pytest -q tests/
```
