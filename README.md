# us311: 311 requests from US cities, in one clean layout

Residents report potholes, missed trash pickups, noise and other everyday problems to their city's 311 service. Many cities publish these requests, but each in its own way. `us311` downloads them straight from the cities' own data portals and saves them all with the same 26 columns, so that you can compare cities.

It covers 118 cities and counties. You need no account and no API key.

## Setup

You need [Python](https://www.python.org/downloads/) 3.10 or newer.

```bash
pip install us311
```

If your computer then does not find the `us311` command, use `python -m us311` instead. Cities change their portals, so update now and then with `pip install --upgrade us311`.

## Usage

```bash
us311 list                                      # every place you can fetch
us311 list --state CA                           # only one state
us311 fetch "Pittsburgh, PA"                    # its newest full year, as a CSV file
us311 fetch "Pittsburgh, PA" --year 2026        # this year so far
us311 fetch "Austin, TX" --year 2023-2025       # several years in one file
us311 fetch "Boston, MA" "Bend, OR" --folder data --format parquet
us311 fetch "New York, NY" --limit 1000         # a quick look at a big city
```

```text
$ us311 fetch "Pittsburgh, PA"
Pittsburgh, PA: reading its requests ...
Pittsburgh, PA: saved 94,600 requests from 2025 in pittsburgh_pa_311_2025.csv
```

Most places take less than a minute. The largest cities, and a few with slow servers, can take an hour.

## What you get

One row per request. A column stays empty when the city does not publish it.

| Columns | What they hold |
|---|---|
| `place_geoid`, `city`, `state`, `dataset_year` | Where and when. `place_geoid` is the Census code of the place, or of the county. `dataset_year` is empty when the city gives no dates. |
| `request_id`, `created_at`, `closed_at`, `updated_at`, `due_at`, `days_to_close` | The request and its dates |
| `status`, `category`, `subcategory`, `channel`, `priority`, `sla_ontime`, `agency` | The city's own words |
| `canonical_status`, `canonical_category`, `canonical_channel` | The same in shared terms: open or closed, one of 14 kinds of problems (or `other_unclassified`), and phone, digital, internal or other |
| `zip_code`, `neighborhood`, `ward_district`, `latitude`, `longitude` | The location |
| `source_attribution` | The city and the address of its dataset |

**Privacy.** Names, phone numbers, emails, street addresses, free text and photos are left out. Requests about housing or homelessness also lose their ID, their time of day and their exact location.

## Good to know

- **Feeds differ.** Some places publish only some kinds of requests, or have stopped updating. `us311 list` says which. Compare like with like.
- **Times keep the city's own clock.** Some cities write local time, others UTC, and a few have changed. [This table](https://github.com/dipteshmaj/us-311-pipeline/blob/main/verification/request_clocks.csv) shows which, as far as the hours of the requests tell. `days_to_close` is not affected.
- **Cities remove requests.** Some list only their latest weeks or months. You get what the city lists today.
- **Portals change and break.** On December 27, 2026, we could read 115 of the 118 places. Fort Collins, CO, Richmond, CA and St. Paul, MN had closed or broken portals. If another place fails, try again later, or [tell us](https://github.com/dipteshmaj/us-311-pipeline/issues).
- **The data belong to the cities.** Check the publisher's terms before you share them; [this table](https://github.com/dipteshmaj/us-311-pipeline/blob/main/verification/source_license_matrix.csv) lists what we found.
- **Prefer a website?** <https://kripon.com/us> has maps and profiles of the same data. Downloads there need a free account, which we approve.

## The paper

The same code is behind this paper:

> **Standardizing United States 311 Open Data: Multi-Platform Discovery, Schema Drift Analysis, Cross-City Normalization, and Web Dissemination**
> Diptesh Majumdar (Microsoft) and Kuheli Sai (Miami University)

To check its numbers and run the tests:

```bash
git clone https://github.com/dipteshmaj/us-311-pipeline && cd us-311-pipeline
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/reproduce_tables.py
pytest -q tests/
```

| Folder | Contents |
|---|---|
| `backend/app/sources/three11/` | The code: finding feeds, reading ten kinds of data portals, matching columns, checking dates, sorting categories, and the `us311` command (`cli.py`). `catalog_sources.json` lists the 119 open feeds. |
| `verification/` | The files behind the paper's tables. Its [README](https://github.com/dipteshmaj/us-311-pipeline/blob/main/verification/README.md) explains each one. |
| `scripts/` | `reproduce_tables.py` recomputes the paper's main tables, `replay_downloads.py` rebuilds its 48-city medians from downloaded rows, `request_clocks.py` finds out which clock a place uses, and `build_public_files.py` shows how we made the verification files. |
| `tests/` | Tests for the rules, the monthly refresh of our website, the downloads and the command. |

**What is not here.** The paper catalogs 169 feeds. We do not redistribute 50 of them, because of vendor hosting or copyright, terms that forbid reuse, or residents' contact details. They all appear as `restricted`, because naming the reason would point to the feeds that expose residents. The file that names them (`private_rules.json`) is private, so the code logs a warning when it is missing. The website's own code is not here either.

## License

The code and the verification files are under the MIT License. City data stay under each publisher's terms.
