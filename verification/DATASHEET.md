# Datasheet for the US 311 Standardized Open-Data Corpus (`kripon.com/us`)

Following Gebru et al. (2021), *Datasheets for Datasets*, this document details the motivation, composition, collection, preprocessing, privacy controls, distribution terms, and maintenance of the US 311 Standardized Open-Data Corpus.

## 1. Motivation
- **Purpose:** Enable reproducible, multi-city urban informatics, civic service-delivery benchmarking, and schema-evolution research across United States municipalities without requiring each research team to independently discover, parse, and normalize incompatible municipal 311 feeds.
- **Creators:** US Data Portal (`https://kripon.com/us`; standalone 311 pipeline & verification repository at `https://github.com/dipteshmaj/us-311-pipeline`).
- **Funding:** Independent academic research infrastructure; no commercial sponsorship.

## 2. Composition
- **Cataloged Jurisdictions (`us_311.db`):** All 32,330 US Census Places and 3,222 counties linked to 2024 US Census Bureau TIGER/Line geographies, including 392 cataloged 311/top-351 jurisdictions across 38 states and Washington, DC:
  - **142 verified row-level datasets** (132 Census Places [130 incorporated + 2 CDPs] + 10 counties; 140 schema-harvested; 138 successfully extracted; 4 cataloged but currently unextractable upstream: Durham NC, St. Paul MN, El Paso TX, Chapel Hill NC).
  - **6 aggregate/dashboard-only cities** (no downloadable per-call data).
  - **2,571 cleaned candidate intake portals** (`dedicated_311_portal`, after demoting 102 generic fallback homepages and 36 CivicPlus `/311/` collisions) and **336 countywide reporting portals**.
- **Extracted Row Populations (138 jurisdictions):** 16,381,896 complete, uncapped service-request records archived and replayed across 138 Zstandard-compressed Apache Parquet files (1.16 GB total; zero row caps).
- **Provenance Tiers (142 row-level jurisdictions):**
  - *Tier (i) Official Municipal / County Open-Data Portals (109):* 89 served official open-data places (85 non-share-alike + 4 standalone share-alike), 8 open counties, 3 unextracted open places, and 9 restricted places (3 commercial-vendor `copyrightText`, 1 PII-restricted FeatureServer, 5 Terms-of-Use restricted).
  - *Tier (ii) Vendor-Hosted / SeeClickFix-Derived Feeds (32):* All 32 restricted (29 extracted places including 3 PII-restricted FeatureServices, 1 unextracted place [Chapel Hill NC], and 2 counties).
  - *Tier (iii) Public Municipal Web-Map JSON Feed (1):* Fort Wayne, IN (`access_method = json`, restricted).

## 3. Collection Process
- **Discovery Frame:** Systematic keyword-based API crawl across Socrata Discovery API, ArcGIS Online REST Search, six municipal CKAN portals, OpenDataSoft, CARTO, Direct CSV/ZIP, and Open311 GeoReport v2 matched spatially via `shapely` `STRtree` against all 32,330 2024 TIGER/Line Census Place polygons and 3,222 counties, supplemented by a targeted audit of all 351 places $\ge 100{,}000$ population and a zero-cutoff website scan across 12,520 place and 3,080 county websites.
- **Collection Window:** December 2026 (exact release tag and SHA-256 checksums in `https://github.com/dipteshmaj/us-311-pipeline`).
- **Sampling Modes:** 100% of all 138 extracted jurisdictions are archived uncapped (`sampling_mode = Full`, zero artificial row caps), including complete full-year archives for every megacity (NYC 3.66M, Chicago 1.96M, Baltimore 931k, SF 872k, Sacramento 570k, Philadelphia 519k, South Bend 489k, Dallas 464k, DC 441k, LA 423k, Prince George's County 411k, Charlotte 360k, San Jose 341k, Seattle 338k, Miami-Dade County 323k, Austin 299k, Boston 276k, Hialeah 253k, and Nashville 248k).

## 4. Preprocessing, Cleaning & Privacy Minimization
- **Four-Layer Normalizer (`three11/`):** Deterministic lexical token normalization, 33 canonical semantic slots (32 non-surrogate-key; 30 strictly non-GIS), `[0, 3650]`-day closed-duration bounds with unbounded compact `array('d')` exact quantiles (`RESERVOIR_LIMIT = None`, zero reservoir variance), 3-way resident-vs-internal channel classification, and 14-bucket canonical urban-issue taxonomy.
- **Named Direct-Contact Column Removal at Rest:** `ParquetStreamWriter` drops named direct-contact PII columns (`reporter_email`, `reporter_phone`, `reporter_name`, `caller_email`, `caller_phone`, `caller_name`, `citizen_email`, `citizen_phone`, `customer_email`, `customer_phone`) at ingestion. Existing Parquet archives for 6 jurisdictions (4 municipal ArcGIS FeatureServices withheld by name pending responsible disclosure + 2 SeeClickFix API feeds) had those named contact columns purged at rest.
- **Incidental Free-Text PII & Sensitive-Location Mitigation:** Regex scanning of 287,434 non-empty free-text `description`/`status_notes` rows across 59 cities detected email strings in 0.102% and phone patterns in 0.836%. Accordingly:
  - Public city web pages expose zero free-text, street-address, or resident-photo columns and apply `_is_safe_public_category()` to suppress singleton/address-like category labels.
  - Constant 26-column exports (`export_rows.py`) strip free-text, street-address, photo, direct-PII, narrative category, free-text `details` subcategory, employee-assignee, numeric SLA target-day integers, and unmapped columns on the fly; coarsen `homelessness_encampments` (355,010 served rows) and `housing_buildings` (805,041 served rows) coordinates to 3 decimals ($\approx 111$ m latitude, $\approx 85$ m longitude at $40^\circ$N); and blank `request_id` on those sensitive rows.
  - Restricted metadata (`dataset_url`, `open_data_url`, `source_url`, `parse_notes`, generic `dataset_name`, and unsafe ArcGIS `portal_url`) is scrubbed uniformly across all 40 restricted places so the 4 PII-restricted feeds cannot be singled out.
- **Responsible Disclosure & Ethics Posture:** Because this project analyzes exclusively publicly published municipal administrative records without human interaction or private-record linkage, it was conducted outside formal Institutional Review Board (IRB) review (formal non-human-subjects determination pending). Four municipal ArcGIS FeatureServices publishing unredacted resident contact columns were identified during automated schema inspection, immediately blocked from redistribution (`HTTP 403`), purged of those named contact columns at rest, and redacted across all public artifacts (zero identifying names, GEOIDs, or URLs appear in `us-311-pipeline`).

## 5. Uses & Limitations
- **Intended Uses:** Cross-city urban-service benchmarking, schema-evolution and table-integration research, civic data-quality monitoring, and open-data policy analysis.
- **Out-of-Scope Uses:** Individual resident identification, commercial resale of restricted records, or uncalibrated ranking of municipalities without conditioning on `three11_data_status`, `three11_sampling_mode`, `months_covered`, and information-call shares (`general_inquiry`).

## 6. Distribution & Access Terms
- **Code & Derived Verification Tables:** Released publicly under the MIT License (`LICENSE`) in `https://github.com/dipteshmaj/us-311-pipeline` (separate from upstream municipal data terms, inventoried per source in `verification/source_license_matrix.csv`).
- **Public Portal Exploration:** Free, no sign-in required at `https://kripon.com/us` (interactive maps, city profiles, and 311 availability links for all 32,330 Census Places).
- **Per-Record Downloads (`/api/export/311/rows`, `/api/export/city/{geoid}/311/{csv,raw}`):** Free upon academic/civic OAuth allow-list approval across **89 served official municipal open-data places** (15,206,213 uncapped rows):
  - **85 places not identified as Share-Alike** downloadable in combined multi-city CSV/Parquet bundles (`cities=all`), including 39 explicitly verified open licenses, 15 permissive municipal Open Data Terms of Use (with Chicago and Honolulu required modified-data disclaimers embedded in `source_attribution`), 8 California AB 169 statutory open-data portals, 3 open DCAT-US portal-default sites, and 20 silent official municipal portals.
  - **4 standalone-only Share-Alike places** (Somerville MA [ODbL 1.0], Cleveland OH [ODbL 1.0], Cary NC [ODbL 1.0], Miami FL [CC BY-SA 4.0]): multi-city API requests mixing any Share-Alike city return `HTTP 400`, and every standalone row embeds the full license URL.
  - **42 restricted feeds** (40 places + 2 counties — including 5 Tier-(i) cities restricted after our live Terms-of-Use audit: Largo FL, Syracuse NY, Bellevue WA, Evanston IL, Scottsdale AZ) return `HTTP 403` across all row/bundle download endpoints.

## 7. Maintenance & Takedown
- **Refresh & Propagation:** Monthly automated refreshes (`us-311-refresh.timer`) propagate upstream municipal purges or redactions while freezing completed calendar years after $\ge 90$ days of post-year-end follow-up.
- **Takedown Contact:** Repository issues via `https://github.com/dipteshmaj/us-311-pipeline/issues` for immediate source removal or redaction.
