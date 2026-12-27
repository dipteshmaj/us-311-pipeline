"""
The `us311` command: list the open 311 feeds we know, and save the requests of
any of them as one clean file with the 26 columns of `export_rows`.
"""

import argparse
from datetime import datetime, timedelta, timezone
import difflib
import logging
import os
from pathlib import Path
import re
import sys
import tempfile
import time

from . import export_rows, normalize, schema_harvest, year_files

NOTHING = (normalize.NO_ROWS, "no table for", "table year")
KINDS = {
    "comprehensive_active": "all kinds",
    "comprehensive_archived": "all kinds, no longer updated",
    "partial_subset": "some kinds only",
}


class FetchError(Exception):
    """Why the requests of a place could not be saved."""


def load_feeds() -> list:
    """The feeds of the catalog in a format that we can read."""
    return [f for f in schema_harvest.load_catalog()
            if any(t["kind"] in schema_harvest.HARVESTERS for t in f["tables"])]


def place_name(feed: dict) -> str:
    """A place as people write it: "Indianapolis, IN"."""
    return f"{re.sub(r' *[(].*?[)]', '', feed['jurisdiction'])}, {feed['state']}"


def _words(text: str) -> list:
    words = re.findall(r"[a-z0-9]+", re.sub(r"['’.]", "", text.lower()))
    return ["st" if word == "saint" else word for word in words]


def _names(feed: dict) -> tuple:
    """What a place goes by: first its own names, then shorter or longer ones."""
    full = place_name(feed).rsplit(",", 1)[0]
    short = " ".join(_words(re.split(r"[-/]", full)[0]))  # Nashville-Davidson
    return (
        {feed["place_geoid"], feed["county_fips"], " ".join(_words(full))},
        {short, f"{short} city"},
    )


def find_feed(place: str, feeds: list) -> dict:
    """The feed of "Pittsburgh, PA", or of a Census code such as 4261000."""
    words, state = _words(place), None
    if len(words) > 1 and words[-1].upper() in {f["state"] for f in feeds}:
        state = words.pop().upper()
    for level in (0, 1):
        hits = [f for f in feeds if " ".join(words) in _names(f)[level]
                and state in (None, f["state"])]
        if len(hits) == 1:
            return hits[0]
        if hits:
            raise FetchError("add the state: " + " or ".join(map(place_name, hits)))
    known = {place_name(f).lower(): place_name(f) for f in feeds}
    near = [known[n] for n in difflib.get_close_matches(place.lower(), known)]
    raise FetchError("not a place with an open 311 feed that we know. "
                     + (f"Similar: {'; '.join(near)}. " if near else "")
                     + "`us311 list` shows them all")


def _reason(error: str, year) -> str:
    if error.startswith(NOTHING):
        return (f"no requests from {year}. Leave out --year to get the newest year it has"
                if year else "its portal lists no requests now")
    if error == "no request dates":
        return "its requests have no dates, so leave out --year"
    return f"its server did not send everything ({error}). Try again later"


def _newest_year(read, limit) -> dict:
    """
    The newest full year of a feed: one with requests in at least ten months,
    90 days after it ended. Else its newest finished year, else this year.
    """
    now, best = datetime.now(timezone.utc), None
    newest = (now - timedelta(days=90)).year - 1
    for year in (newest, *range(newest + 1, now.year + 1), *range(newest - 1, 2009, -1)):
        if best and year > newest:
            continue
        got = read(year)
        if got["status"] == "ok":
            if limit or got["is_complete_year"] or year > newest:
                return got
            best = best or got  # a part of a year: an older one may be full
        elif got["error"] == "no request dates":
            return read(None)
        elif not got["error"].startswith(NOTHING):
            return got
        elif best:
            break
    return best or read(None)


def fetch(feed: dict, years=(), file_format: str = "csv", folder=".",
          limit: int = None) -> tuple:
    """
    Read a feed's requests from its own portal and save them. Returns (path,
    rows, years, problems). Without `years` it takes the newest full year.
    """
    Path(folder).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        tables, columns, unread = schema_harvest.read_feed(feed, years)
        failed = f"{unread[0]['http_status']} for {unread[0]['table_name']}" if unread else ""
        if not tables:
            raise FetchError(f"its server did not answer ({failed}). Try again later")

        # A year with fewer rows than this counts as empty.
        most = limit and max(limit, normalize.MIN_YEAR_ROWS)

        def _read(year):
            for wait in (15, 0):  # most problems of a portal pass quickly
                got = normalize.process_source(
                    feed, tables, columns, Path(tmp), None, most, True, year, bool(year))
                if got["status"] != "error" or not wait:
                    break
                time.sleep(wait)
            return got

        specs, rows, dated, problems = [], 0, set(), []
        for year in years or (None,):
            got = _read(year) if year else _newest_year(_read, limit)
            if got["status"] != "ok":
                problems.append(_reason(got["error"], year) + (
                    f" (one of its tables could not be read: {failed})" if failed else ""))
                continue
            fields = columns[got["table_key"]]
            has_dates = any(year_files.years_in_file(got["parquet_path"], fields))
            specs.append({**export_rows.feed_spec(
                feed, got["parquet_path"], fields, got["year"] if has_dates else None),
                "limit": limit})
            rows += min(got["rows"], limit or got["rows"])
            if has_dates:
                dated.add(got["year"])
        if not specs:
            raise FetchError("; ".join(problems))
        span = "-".join(map(str, sorted({min(dated), max(dated)}))) if dated else ""
        name = "_".join([*_words(place_name(feed)), "311", *([span] if span else [])])
        path = Path(folder) / f"{name}.{file_format}"
        part = path.with_name(f"{path.name}.part")
        try:
            with open(part, "wb") as out:
                for chunk in (export_rows.stream_parquet if file_format == "parquet"
                              else export_rows.stream_csv)(specs):
                    out.write(chunk)
            part.replace(path)
        finally:
            part.unlink(missing_ok=True)
    return path, rows, span, problems


class _Progress(logging.Handler):
    """Shows how many requests have arrived, on one line of a terminal."""

    def emit(self, record):
        print(f"\r  {record.args[0]:,} requests so far ", end="", file=sys.stderr, flush=True)


def _say(text: str, out=None) -> None:
    """Print a line in place of the progress line."""
    if sys.stderr.isatty():
        print("\r" + " " * 36 + "\r", end="", file=sys.stderr, flush=True)
    print(text, file=out or sys.stdout, flush=True)


def _list(state: str) -> int:
    feeds = [f for f in load_feeds() if state in (None, f["state"])]
    if not feeds:
        _say(f"No open 311 feed for {state}. Write a state as two letters, such as PA.", sys.stderr)
        return 1
    rows = sorted((place_name(f), KINDS[f["dataset_scope"]], f["dataset_name"]) for f in feeds)
    rows.insert(0, ("PLACE", "REQUESTS", "DATASET"))
    wide = [max(len(r[i]) for r in rows) for i in (0, 1)]
    for name, kinds, dataset in rows:
        print(f"{name:<{wide[0]}}  {kinds:<{wide[1]}}  {dataset}")
    return 0


def _fetch_all(args) -> int:
    failed = 0
    for place in args.places:
        try:
            feed = find_feed(place, load_feeds())
            place = place_name(feed)
            _say(f"{place}: reading its requests ...", sys.stderr)
            path, rows, span, problems = fetch(
                feed, args.year, args.format, args.folder, args.limit)
        except FetchError as exc:
            _say(f"{place}: {exc}.", sys.stderr)
            failed += 1
            continue
        _say(f"{place}: saved {'the first ' if args.limit else ''}{rows:,} requests "
             f"{f'from {span}' if span else '(they have no dates)'} in {path}")
        for problem in problems:
            _say(f"{place}: {problem}.", sys.stderr)
        if feed["dataset_scope"] == "partial_subset":
            _say(f"{place}: this feed has some kinds of requests only: {feed['dataset_name']}.")
    return 1 if failed else 0


def _years(text: str) -> list:
    """2025, or 2023-2025."""
    found = re.fullmatch(r"(20\d\d)(?:-(20\d\d))?", text)
    if not found:
        raise argparse.ArgumentTypeError("write a year such as 2025, or years such as 2023-2025")
    first, last = int(found[1]), int(found[2] or found[1])
    return list(range(first, last + 1))


def _count(text: str) -> int:
    if not text.isdigit() or int(text) < 1:
        raise argparse.ArgumentTypeError("write a number above 0")
    return int(text)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="us311", description="Fetch 311 service requests from US cities and counties.",
        epilog="The data stay under each publisher's own terms.")
    commands = parser.add_subparsers(dest="command", required=True)
    known = commands.add_parser("list", help="show the places whose requests you can fetch")
    known.add_argument("--state", type=str.upper, help="only this state, such as PA")
    get = commands.add_parser("fetch", help="save the requests of one or more places")
    get.add_argument("places", nargs="+", metavar="PLACE", help='such as "Pittsburgh, PA"')
    get.add_argument("--year", type=_years, default=(),
                     help="2025 or 2023-2025 (default: the newest full year)")
    get.add_argument("--format", choices=("csv", "parquet"), default="csv")
    get.add_argument("--folder", default=".", help="where to save the files (default: here)")
    get.add_argument("--limit", type=_count, metavar="N",
                     help="keep only the first N requests of each year, for a quick look")
    args = parser.parse_args(argv)
    logging.getLogger(__package__).addHandler(logging.NullHandler())
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")
    if args.command == "fetch" and sys.stderr.isatty():
        rows = logging.getLogger(f"{__package__}.metrics")
        rows.setLevel(logging.DEBUG)
        rows.addHandler(_Progress())
    try:
        return _list(args.state) if args.command == "list" else _fetch_all(args)
    except KeyboardInterrupt:
        print("\nStopped.", file=sys.stderr)
        return 130
    except BrokenPipeError:  # the reader, such as `head`, has seen enough
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return 0
    except OSError as exc:
        print(f"Could not save the file: {exc}", file=sys.stderr)
        return 1
