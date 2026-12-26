# US 311 open-data pipeline and verification files

Code and evidence for the paper:

> **Standardizing United States 311 Open Data: Multi-Platform Discovery, Schema Drift Analysis, Cross-City Normalization, and Web Dissemination**
> Diptesh Majumdar (Microsoft) and Kuheli Sai (Miami University)

Live portal: <https://kripon.com/us>

## What is here
| Folder | Contents |
|---|---|
| `backend/app/sources/three11/` | The pipeline: finding feeds, reading ten kinds of data portals, matching columns, checking dates, sorting categories, one file per year, a refresh that never loses rows, and privacy-minimized downloads. `catalog_sources.json` lists the 119 open feeds. |
| `verification/` | The files behind the paper's tables. Its README explains each one. |
| `scripts/reproduce_tables.py` | Recomputes the paper's main tables from those files. |
| `scripts/replay_downloads.py` | Rebuilds the paper's 48-city medians from rows you download from the portal. |
| `scripts/build_public_files.py` | How we built the files from our full database. |
| `tests/` | Tests for the rules, the refresh, the downloads and the verification files. |

## Try it
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/reproduce_tables.py
pytest -q tests/
```

## What is not here
- **Restricted feeds.** The paper catalogs 169 feeds. We do not redistribute 50 of them, because of vendor hosting or copyright, terms that forbid reuse, or residents' contact details. They all appear the same way here, as `restricted`, because naming the reason would point to the feeds that expose residents. The rules file that names them (`private_rules.json`) is private, so the code logs a warning when it is missing.
- **City records.** Row downloads are on the portal, for the 116 feeds we may share.
- **The website** (React front end and sign-in).

## License
The code and verification files are under the MIT License. City data stay under each publisher's terms; see `verification/source_license_matrix.csv`.
