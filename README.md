# US 311 Open-Data Standardization Pipeline & Verification Artifacts

Standalone open-source release of the multi-platform discovery, schema-harvesting, four-layer deterministic normalization, privacy-minimized streaming export, and verification suite backing the paper:

> **Standardizing United States 311 Open Data: Multi-Platform Discovery, Schema Drift Analysis, Cross-City Normalization, and Web Dissemination**  
> Kuheli Sai (Miami University) and Diptesh Majumdar (Microsoft)  
> Live portal: <https://kripon.com/us>

## Scope & Licensing
- **Software, rules, tests, and verification tables (`MIT License`):** Everything in this repository—the 11 `three11` pipeline modules (`backend/app/sources/three11/`), standalone unit and artifact-reproducibility tests (`tests/`), audit scripts (`scripts/`), and all 17 CSV/JSON audit artifacts plus Gebru et al. datasheet (`verification/`)—is released under the MIT License (`LICENSE`).
- **Upstream municipal 311 data terms:** Distinct from this repository's MIT License. Per-source upstream API and live Terms of Use / DCAT-US audit results across all 109 Tier-(i) portals are inventoried in `verification/source_license_matrix.csv` (89 served official open-data places = 85 non-share-alike + 4 standalone-only share-alike; 42 restricted feeds blocked with HTTP 403).
- **Private deployment boundary:** The live React/Leaflet frontend, OAuth allow-list routes, and unrelated portal/scraper modules remain in a separate private deployment repository.
- **Privacy attestation:** Zero identifying names, GEOIDs, URLs, or resident records from the four PII-exposing municipal feeds ever entered any commit of this repository (redacted as `city_pii_redacted_1..4` across verification CSVs).

## Quick Verification
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
PYTHONPATH=backend pytest -q tests/
```
