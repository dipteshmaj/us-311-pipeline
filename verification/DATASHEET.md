# Datasheet: US 311 open-data corpus

This follows Gebru et al. (2021), *Datasheets for Datasets*. Numbers are from December 2026 and match the paper.

## Motivation
- **Purpose:** compare municipal 311 service requests across US cities without each team having to find, parse and standardize the feeds again.
- **Creators:** Diptesh Majumdar and Kuheli Sai. Portal: <https://kripon.com/us>. Code: <https://github.com/dipteshmaj/us-311-pipeline>.

## Composition
- **Feeds:** 169 row-level feeds from 156 places and 13 counties in 39 states and Washington, DC. 166 have harvested schemas and 164 are archived. SeeClickFix's own platform-wide API is not counted: it returns only the requests shown in the vendor's app.
- **Rows:** 18,004,055 requests in the year each feed is shown with, and 19,221,358 in all archived years. They fill 233 Parquet files (1.32 GB), one per feed and calendar year.
- **Years:** 105 feeds are shown with 2025, 31 with an earlier year and 28 with 2026 to date. A feed is shown with its latest finished year that has requests in at least ten months, else its latest finished year, else 2026.
- **Restricted feeds:** 50 of the 169 are not redistributed (see Distribution).

## Collection
- **Finding feeds:** national searches of Socrata, ArcGIS Online, CKAN, OpenDataSoft, CARTO, direct files and Open311, a scan of place and county websites, and a hand check of all 883 places with at least 50,000 residents.
- **Dates:** feeds were captured on December 11-15, 2026. Brookline, Los Angeles, Pittsburgh and San Diego were captured on December 25.
- **Completeness:** no row caps. A year that a publisher splits across tables is joined (Los Angeles, San Diego), and a table that holds many years is split by the year each request was created.

## Processing and privacy
- **Standard form:** 33 standard fields, checked timestamps, open or closed status, intake channel, and 14 issue categories. The rules are fixed code, so the same input always gives the same output.
- **Contact columns:** columns that hold a resident's name, email, phone or address are dropped when a feed is archived.
- **Housing and homelessness:** a request can point to one household or person. Any exported row about them, by category, raw label or agency, loses its request ID and time of day, and its coordinates are rounded to three decimals (about 111 m of latitude).
- **Never exported:** free text, street addresses, photos, employee names and columns we do not standardize. A scan of 287,434 free-text rows in 59 cities found email patterns in 0.102% and phone patterns in 0.836%.
- **What remains possible:** the exports are privacy-minimized, not anonymous. A date, category and district can still match a record in the publisher's own file.
- **Ethics:** the study uses only public government records, with no contact with residents and no linkage to private records. It was done without Institutional Review Board review; Miami University's Office of Research Integrity will be consulted before final publication. Public endpoints of 29 local governments were found to expose residents' contact details: 13 feeds in the catalog, all blocked, and 16 others that were never archived. Their publishers are to be notified before final publication, and we name none of them.

## Uses
- **Good for:** comparing cities, studying how schemas change, checking the quality of civic data, and studying open-data policy.
- **Not for:** identifying residents, reselling restricted records, or ranking cities without checking what each feed covers. Some cities log every phone inquiry and others only work orders. Use `three11_benchmark_cohort`, `three11_months_covered` and the share of general inquiries.

## Distribution
- **This repository:** MIT License for the code and the verification files. Upstream city data stay under each publisher's terms.
- **Portal:** browsing needs no account. Row downloads need free approval and cover 106 places (17,103,216 rows) and 9 counties (425,951 rows).
  - 41 places have an explicit open license, 4 a share-alike license (downloaded one at a time), and 18 permissive terms of use. 10 California portals are covered by the state's open-data law (Government Code section 7922.680). 3 rely on the portal's default license, and 30 state no license; we remove a feed on request.
- **Blocked:** the other 50 feeds return HTTP 403 for every row download.

## Maintenance
- A monthly refresh job is designed to update current years and to freeze a finished year after 90 days of follow-up. The corpus described here is a single snapshot; that job has not updated it.
- To ask for a correction or removal, open an issue at <https://github.com/dipteshmaj/us-311-pipeline/issues>.
