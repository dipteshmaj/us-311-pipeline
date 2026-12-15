# US 311 Open-Data Standardization Pipeline & Verification Artifacts

Standalone open-source release of the multi-platform discovery, schema-harvesting, four-layer deterministic normalization, privacy-minimized streaming export, and verification suite backing the paper:

> **Standardizing United States 311 Open Data: Multi-Platform Discovery, Schema Drift Analysis, Cross-City Normalization, and Web Dissemination**  
> Diptesh Majumdar (Microsoft) and Kuheli Sai (Miami University)  
> Live portal: <https://kripon.com/us>

## Scope & Licensing
- **Software, rules, tests, and verification tables (`MIT License`):** Everything in this repository—the 12 `three11` pipeline modules (`backend/app/sources/three11/`), standalone unit and artifact-reproducibility tests (`tests/`), audit scripts (`scripts/`), and all 18 CSV/JSON audit artifacts (including `verification/all_883_places_50k_311.csv` covering all 883 US Census Places with >= 50,000 residents) plus Gebru et al. datasheet (`verification/`)—is released under the MIT License (`LICENSE`).
- **Upstream municipal 311 data terms:** Distinct from this repository's MIT License. Per-source upstream API and live Terms of Use / DCAT-US audit results across all 170 cataloged row-level portals (137 Tier-(i) official portals) are inventoried in `verification/source_license_matrix.csv` (106 served official open-data places [102 non-share-alike + 4 standalone-only share-alike] + 9 served open counties = 115 jurisdictions / 16.26M rows; 52 restricted feeds blocked with HTTP 403).
- **Private deployment boundary:** The live React/Leaflet frontend, OAuth allow-list routes, and unrelated portal/scraper modules remain in a separate private deployment repository.
- **Privacy attestation:** Zero identifying names, GEOIDs, URLs, or resident records from PII-exposing municipal or county feeds are disclosed in verification artifacts or the catalog (redacted as `city_pii_redacted_*` / `county_pii_redacted_*`).

## Quick Verification
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=backend pytest -q tests/
```
