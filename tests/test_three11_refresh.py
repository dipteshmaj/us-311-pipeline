"""Tests for the unattended 311 refresh and the `us311` command, run against a small fake data portal."""

import csv
from datetime import date, datetime, timedelta, timezone
import io
import json
from pathlib import Path
import re
import shutil
import sys
from types import SimpleNamespace
from urllib.parse import parse_qs
import zipfile

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.sources.three11 import (  # noqa: E402
    cli, db, export_rows, metrics, normalize, portal_rows, queries, refresh,
    schema_harvest, year_files,
)

DEC = datetime(2026, 12, 20, tzinfo=timezone.utc)
NAMES = ("sr_number", "created_date", "status", "complaint_type", "reporter_email")
TYPES = {"created_date": "esriFieldTypeDate", "open_date": "esriFieldTypeDate"}


class FakePortal:  # pylint: disable=too-few-public-methods
    """Answers ArcGIS layer, count and page requests from lists of rows."""

    def __init__(self, layers: dict):
        self.layers = layers  # {address: (columns, rows)}
        self.files = {}  # {address: bytes}
        self.asked = []
        self.fails_after = {}  # {address: rows served before every page fails}
        self.uncounted = set()  # addresses that never answer a row count
        self.large = {}  # {address: whether it really sends the large pages it offers}

    def __call__(self, request):
        url = str(request.url).split("?", 1)[0]
        if url in self.files:
            return httpx.Response(200, content=self.files[url])
        sent = request.url.query or request.content
        ask = {k: v[0] for k, v in parse_qs(sent.decode()).items()}
        layer = url.removesuffix("/query")
        if layer not in self.layers or len(request.url.query) > 2048:
            return httpx.Response(404, json={"error": {"code": 400}})
        names, rows = self.layers[layer]
        if not url.endswith("/query"):
            return httpx.Response(200, json={
                "name": layer.split("/")[-3], "maxRecordCount": 20,
                "advancedQueryCapabilities": {
                    "supportsPagination": True,
                    "supportsMaxRecordCountFactor": layer in self.large},
                "fields": [{"name": n, "type": TYPES.get(n, "esriFieldTypeString")}
                           for n in names]})
        years = re.findall(r"'(\d{4})-01-01", ask["where"])
        if years:
            made = ask["where"].split(" ", 1)[0]
            rows = [r for r in rows if r[made][:4] == years[0]]
        for name, like in re.findall(r"(\w+) LIKE '([^']+)'", ask["where"]):
            rows = [r for r in rows if re.fullmatch(like.replace("%", ".*"), r[name])]
        if "returnCountOnly" in ask:
            return httpx.Response(200, json=(
                {"error": {"code": 504}} if layer in self.uncounted
                else {"count": len(rows)}))
        self.asked.append(ask["outFields"])
        start = int(ask.get("resultOffset", 0))
        factor = int(ask.get("maxRecordCountFactor", 1))
        if start >= self.fails_after.get(layer, 10**9) or (
                factor > 1 and not self.large[layer]):
            return httpx.Response(200, json={"error": {"code": 504}})
        page = rows[start:start + min(int(ask["resultRecordCount"]), 20 * factor)]
        return httpx.Response(200, json={
            "features": [{"attributes": r} for r in page],
            "exceededTransferLimit": start + len(page) < len(rows)})


def _rows(ids, status="Open", year=2026):
    return [dict(zip(NAMES, (f"SR-{i}", f"{year}-{1 + i % 12:02d}-10T08:00:00Z",
                             status, "Pothole", f"r{i}@mail.com"))) for i in ids]


@pytest.fixture(name="portal")
def fake_portal(monkeypatch):
    portal, real = FakePortal({}), httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kw: real(
        transport=httpx.MockTransport(portal), **kw))
    monkeypatch.setattr(portal_rows.time, "sleep", lambda _s: None)
    return portal


def _add_feed(conn, folder, portal, sid, held, listed, archived="2026-12-05"):
    """Catalog one city with `held` rows on disk and `listed` rows on its portal."""
    url = f"https://gis.test/{sid}/FeatureServer/0"
    portal.layers[url] = (NAMES, listed)
    db.upsert_source(conn, {
        "source_id": sid, "jurisdiction": sid, "state": "OH",
        "jurisdiction_type": "City", "place_geoid": sid[5:], "platform": "ArcGIS",
        "access_method": "arcgis", "dataset_scope": "comprehensive_active",
        "dataset_name": sid, "dataset_url": url})
    db.upsert_table(conn, {
        "source_id": sid, "table_key": "main", "year_label": "current",
        "table_name": "Requests", "table_url": url, "format": "arcgis"})
    db.replace_table_fields(conn, sid, "main", "current", [
        {"raw_name": n, "raw_type": TYPES.get(n), "sample_values": ["x"],
         "canonical_field": c} for n, c in zip(
            NAMES, ("request_id", "created_at", "status", "category", None))])
    if held:
        path = folder / f"{sid}_2026.parquet"
        writer = metrics.ParquetStreamWriter(path, NAMES)
        writer.write_rows(held)
        db.upsert_archive(conn, {
            "source_id": sid, "table_key": "main", "year": 2026,
            "parquet_path": str(path), "rows_archived": len(held),
            "total_year_rows": len(held), "file_bytes": writer.close(),
            "is_complete_year": 0, "extract_status": "ok",
            "archived_at": f"{archived}T00:00:00+00:00"})
    conn.commit()
    return url


def _archive(path, sid, year=2026):
    conn = db.connect(path)
    row = dict(conn.execute(
        "SELECT * FROM archives_311 WHERE source_id = ? AND year = ?",
        (sid, year)).fetchone())
    conn.close()
    table = metrics.pq.read_table(row["parquet_path"])
    return row, table


def _leave_a_killed_run(live):
    """Leave the journal of a run that was killed while it wrote to its copy."""
    copy = Path(f"{live}.staging")
    journal = Path(f"{copy}-journal")
    shutil.copy2(live, copy)
    conn = db.connect(copy)
    conn.execute("PRAGMA cache_size = 1")
    for i in range(200):
        db.upsert_source(conn, {
            "source_id": str(i), "jurisdiction": "A", "state": "OH",
            "jurisdiction_type": "City", "platform": "x", "access_method": "x",
            "dataset_scope": "x", "dataset_name": "x" * 3000, "dataset_url": "x"})
    left = journal.read_bytes()
    conn.rollback()
    conn.close()
    journal.write_bytes(left)


def test_refresh_keeps_what_feeds_drop_and_what_failed_pulls_would_lose(tmp_path, portal):
    live, folder = tmp_path / "us_311.db", tmp_path / "parquet_311"
    folder.mkdir()
    conn = db.connect(live)
    conn.commit()
    _leave_a_killed_run(live)
    _add_feed(conn, folder, portal, "city_0000001",
              held=_rows(range(60)), listed=_rows(range(30, 90), "Closed"))
    broken = _add_feed(conn, folder, portal, "city_0000002",
                       held=_rows(range(80)), listed=_rows(range(100)))
    portal.fails_after[broken] = 40
    _add_feed(conn, folder, portal, "city_0000003", held=None, listed=_rows(range(50)))
    _add_feed(conn, folder, portal, "city_0000004", held=_rows(range(30)), listed=_rows(range(30)))
    (folder / "city_0000004_2026.parquet").write_bytes(b"")
    conn.close()

    # Two of four feeds fail, so this run does not count as the monthly one.
    out = refresh.run_refresh(tmp_path / "none.db", live, folder, workers=2, now=DEC)
    assert (out["kind"], out["status"]) == ("monthly", "partial")
    assert sorted(out["problems"]) == ["city_0000002 2026", "city_0000004 2026"]

    # 30 requests left the feed: they stay, and the others got their new status.
    row, table = _archive(live, "city_0000001")
    status = dict(zip(table["sr_number"].to_pylist(), table["status"].to_pylist()))
    assert len(status) == table.num_rows == row["rows_archived"] == 90
    assert (status["SR-5"], status["SR-45"]) == ("Open", "Closed")
    # Only the kept rows were added to the statistics; a full count agrees.
    acc = year_files.accumulate(row["parquet_path"], [
        {"raw_name": n, "canonical_field": c} for n, c in zip(
            NAMES, ("request_id", "created_at", "status", "category", None))])
    conn = db.connect(live)
    stored = dict(conn.execute(
        "SELECT metric_key, value_num FROM city_metrics_311 WHERE source_id = 'city_0000001'"))
    conn.close()
    assert stored["pct_closed"] == 66.667
    assert stored == {m["metric_key"]: m["value_num"] for m in acc.finalize("0000001", "")[0]}
    # The pull that broke off after 40 rows changed nothing.
    row, table = _archive(live, "city_0000002")
    assert (row["rows_archived"], table.num_rows, row["extract_status"]) == (80, 80, "ok")
    assert _archive(live, "city_0000003")[0]["rows_archived"] == 50
    assert not (folder / ".refresh").exists() and not list(tmp_path.glob("*.staging"))
    assert not list(tmp_path.glob("*journal"))
    old = metrics.pq.read_table(folder / ".previous" / "city_0000001_2026.parquet")
    assert old.num_rows == 60 and live.with_suffix(".db.previous").exists()

    # Residents' emails were neither requested nor kept as samples.
    assert portal.asked and not any("email" in a or a == "*" for a in portal.asked)
    conn = db.connect(live)
    assert conn.execute(
        "SELECT sample_values_json FROM schema_fields_311 "
        "WHERE raw_name = 'reporter_email'").fetchall()[0][0] is None
    # After a good one, only the feed that drops requests and the two that
    # failed are read again until next month.
    assert refresh.plan_run(conn, DEC)[0] == "monthly"
    conn.execute("UPDATE refresh_runs_311 SET status = 'ok'")
    db.record_refresh_run(conn, {
        "started_at": "2026-12-20T09", "finished_at": "2026-12-20T10",
        "target_years": "2025", "status": "ok", "notes": "chosen; 0 rows"})
    assert refresh.plan_run(conn, DEC) == ("weekly", [
        (2026, ["city_0000001", "city_0000002", "city_0000004"])])
    assert refresh.plan_run(conn, datetime(2027, 1, 5))[0] == "monthly"
    conn.close()


def test_a_chosen_year_is_read_even_when_we_hold_a_part_of_it(tmp_path, portal):
    live, folder = tmp_path / "us_311.db", tmp_path / "parquet_311"
    folder.mkdir()
    conn = db.connect(live)
    url = _add_feed(conn, folder, portal, "city_0000001", held=_rows(range(60)), listed=[])
    conn.close()
    for ids in (range(30), range(20, 80)):
        portal.layers[url] = (NAMES, _rows(ids, year=2025))
        out = refresh.run_refresh(tmp_path / "none.db", live, folder, now=DEC,
                                  chosen=[(2025, ["city_0000001"])])
        assert (out["kind"], out["status"], out["problems"]) == ("chosen", "ok", {})
    assert _archive(live, "city_0000001", 2025)[1].num_rows == 80
    conn = db.connect(live)
    assert queries.preferred_years(conn) == {"city_0000001": 2025}
    assert refresh.plan_run(conn, DEC)[0] == "monthly"
    conn.close()


def test_a_renamed_column_changes_neither_table_nor_old_files(tmp_path, portal):
    live, folder = tmp_path / "us_311.db", tmp_path / "parquet_311"
    folder.mkdir()
    conn = db.connect(live)
    url = _add_feed(conn, folder, portal, "city_0000001",
                    held=_rows(range(60)), listed=_rows(range(60)))
    conn.close()
    refresh.run_refresh(tmp_path / "none.db", live, folder, now=DEC)
    # The city renames its date column and now lists only the newest requests.
    renamed = ("sr_number", "open_date", "status", "complaint_type")
    portal.layers[url] = (renamed, [
        dict(zip(renamed, (r["sr_number"], r["created_date"], "Closed", "Pothole")))
        for r in _rows(range(40, 70))])
    out = refresh.run_refresh(
        tmp_path / "none.db", live, folder, now=datetime(2027, 1, 5, tzinfo=timezone.utc))
    assert (out["status"], out["problems"]) == ("ok", {})
    row, table = _archive(live, "city_0000001")
    assert (row["table_key"], table.num_rows) == ("main", 70)
    assert table["open_date"].null_count == 0
    assert table["status"].to_pylist().count("Closed") == 30


def test_merging_keeps_rows_without_an_id_or_a_date_of_that_year(tmp_path):
    def _file(name, rows):
        writer = metrics.ParquetStreamWriter(tmp_path / name, NAMES)
        writer.write_rows(rows)
        writer.close()
        return tmp_path / name

    def _row(number, made):
        return dict(zip(NAMES, (number, made, "Open", "Noise", None)))

    odd = [_row("SR-eve", "2027-01-01T02:00:00Z"), _row("SR-undated", None),
           _row(None, "2026-05-05T05:05:05Z")]
    fields = [{"raw_name": n, "canonical_field": c} for n, c in zip(
        NAMES, ("request_id", "created_at", "status", "category", None))]
    old = _file("old.parquet", [
        *_rows(range(60)), *odd, _row(None, "2026-06-06T06:06:06Z")])
    new = _file("new.parquet", [*_rows(range(10, 60)), *odd])
    added, err = normalize._keep_dropped_rows(  # pylint: disable=protected-access
        new, fields, {"parquet_path": str(old), "fields": fields, "rows_archived": 64}, 2026)
    assert (added, err) == (11, None)
    made = metrics.pq.read_table(new)["created_date"].to_pylist()
    assert len(made) == 64 and made.count("2026-05-05T05:05:05Z") == 1
    assert {None, "2027-01-01T02:00:00Z", "2026-06-06T06:06:06Z"} <= set(made)


def test_a_yearly_table_without_a_row_count_is_not_trusted(tmp_path, portal):
    live, folder = tmp_path / "us_311.db", tmp_path / "parquet_311"
    folder.mkdir()
    conn = db.connect(live)
    url = _add_feed(conn, folder, portal, "city_0000001",
                    held=_rows(range(50)), listed=_rows(range(90)))
    yearly = url.replace("city_0000001", "Requests_2026")
    portal.layers[yearly] = portal.layers.pop(url)
    portal.uncounted.add(yearly)
    portal.fails_after[yearly] = 60
    conn.execute("UPDATE source_tables_311 SET year_label = '2026', table_url = ?", (yearly,))
    conn.commit()
    conn.close()
    out = refresh.run_refresh(tmp_path / "none.db", live, folder, now=DEC)
    assert out["problems"] == {"city_0000001 2026": "no answer to a row count"}
    assert _archive(live, "city_0000001")[1].num_rows == 50


def test_january_run_completes_last_year_and_starts_the_new_one(tmp_path, portal):
    live, folder = tmp_path / "us_311.db", tmp_path / "parquet_311"
    folder.mkdir()

    def _day(first, count, status="Open"):
        """One request a day from day `first` of 2026; day 365 is 1 January 2027."""
        return [dict(zip(NAMES, (
            f"SR-{d}", f"{date(2026, 1, 1) + timedelta(d)}T09:00:00Z", status, "Noise", None,
        ))) for d in range(first, first + count)]

    conn = db.connect(live)
    # We hold day 300 to 350; the city lists only its last 60 days.
    _add_feed(conn, folder, portal, "city_0000001",
              held=_day(300, 51), listed=_day(335, 60, "Closed"))
    conn.close()
    monthly = refresh.run_refresh(
        tmp_path / "none.db", live, folder, now=datetime(2027, 2, 5, tzinfo=timezone.utc))
    assert (monthly["status"], monthly["target_years"]) == ("ok", "2026,2027")
    row, table = _archive(live, "city_0000001", 2026)
    assert table.num_rows == 65 and row["is_complete_year"] == 0
    assert table["status"].to_pylist().count("Closed") == 30
    _, table = _archive(live, "city_0000001", 2027)
    assert table["sr_number"].to_pylist() == [f"SR-{d}" for d in range(365, 395)]


def test_a_year_is_read_until_it_was_read_after_april(tmp_path, portal):
    live = tmp_path / "us_311.db"
    conn = db.connect(live)
    _add_feed(conn, tmp_path, portal, "city_0000001", _rows(range(9)), [], "2027-03-05")
    _add_feed(conn, tmp_path, portal, "city_0000002", _rows(range(9)), [], "2027-04-05")
    _add_feed(conn, tmp_path, portal, "city_0000003", None, [])
    conn.close()
    every = [f"city_000000{i}" for i in (1, 2, 3)]
    for month, last_year in ((4, [every[0], every[2]]), (5, [every[0]])):
        dry = refresh.run_refresh(
            tmp_path / "none.db", live, tmp_path, dry_run=True,
            now=datetime(2027, month, 12, tzinfo=timezone.utc))
        assert dry["plan"] == {2026: last_year, 2027: every}


def test_nothing_changes_when_a_refresh_would_lose_rows(tmp_path, portal, monkeypatch):
    live, folder = tmp_path / "us_311.db", tmp_path / "parquet_311"
    folder.mkdir()
    conn = db.connect(live)
    _add_feed(conn, folder, portal, "city_0000001",
              held=_rows(range(60)), listed=_rows(range(30, 90)))
    conn.close()
    monkeypatch.setattr(normalize, "_keep_dropped_rows", lambda *_a: (0, None))
    monkeypatch.setattr(portal, "layers", {
        k: (n, r[:30]) for k, (n, r) in portal.layers.items()})
    with pytest.raises(RuntimeError, match="rows were lost"):
        refresh.run_refresh(tmp_path / "none.db", live, folder, now=DEC)
    row, table = _archive(live, "city_0000001")
    assert row["rows_archived"] == table.num_rows == 60
    conn = db.connect(live)
    assert conn.execute("SELECT status FROM refresh_runs_311").fetchall()[0][0] == "failed"
    conn.close()


def test_dropped_rows_are_found_by_id_or_else_by_time(tmp_path):
    def _file(name, ids, shift=0, slots=("request_id", "created_at")):
        """Requests made one hour apart; `shift` gives each the ID of another."""
        writer = metrics.ParquetStreamWriter(tmp_path / name, NAMES)
        writer.write_rows([{
            "sr_number": f"SR-{i + shift}",
            "created_date": f"2026-11-{1 + i // 24:02d}T{i % 24:02d}:00:00Z",
        } for i in ids])
        writer.close()
        return tmp_path / name, [
            {"raw_name": n, "canonical_field": c}
            for n, c in zip(("sr_number", "created_date"), slots)]

    def _dropped(new, old):
        mask = year_files.dropped_rows(new, old)
        return [i for i, gone in enumerate(mask.to_pylist()) if gone]

    old = _file("old.parquet", range(200))
    closed = [i for i in range(300) if i % 10]  # every tenth request left the list
    assert _dropped(_file("a.parquet", closed), old) == list(range(0, 200, 10))
    # IDs that move to other requests, or no IDs: only what came before the list.
    assert _dropped(_file("b.parquet", range(200), shift=1), old) == []
    recent = [3, *range(50, 300)]  # one old request is still open
    assert _dropped(_file("c.parquet", recent, shift=7), old) == [
        i for i in range(50) if i != 3]
    no_ids = _file("d.parquet", recent, slots=(None, "created_at"))
    assert _dropped(no_ids, old) == [i for i in range(50) if i != 3]
    # A case number that newer requests share does not make an old one listed.
    held, fields = _file("e.parquet", range(300))
    table = metrics.pq.read_table(held)
    numbers = table["sr_number"].to_pylist()
    numbers[10:12] = "SR-200", "SR-201"
    metrics.pq.write_table(table.set_column(
        table.schema.get_field_index("sr_number"), "sr_number", [numbers]), held)
    assert _dropped(_file("f.parquet", range(20, 300)), (held, fields)) == list(range(20))


def test_a_feed_with_very_many_columns_is_read(tmp_path, portal):
    live, folder = tmp_path / "us_311.db", tmp_path / "parquet_311"
    folder.mkdir()
    conn = db.connect(live)
    more = {f"question_{i:03d}_of_the_form": "yes" for i in range(150)}
    rows = [{**r, **more} for r in _rows(range(50))]
    url = _add_feed(conn, folder, portal, "city_0000001", held=None, listed=rows)
    portal.layers[url] = (tuple(rows[0]), rows)
    conn.close()
    out = refresh.run_refresh(tmp_path / "none.db", live, folder, now=DEC)
    assert out["problems"] == {}
    table = _archive(live, "city_0000001")[1]
    assert table.num_rows == 50 and table["question_149_of_the_form"].null_count == 0
    assert "reporter_email" not in table.column_names


def test_large_pages_are_used_only_where_a_server_sends_them(portal):
    url = "https://gis.test/a/FeatureServer/0"
    portal.layers[url] = (NAMES, _rows(range(130)))
    tables, columns, _ = schema_harvest.read_feed(_entry("Troy", "OH", "3977504", url))
    # Large pages: 100 + 30 rows, and a last look that finds nothing more.
    for offered, pages in (({}, 7), ({url: True}, 3), ({url: False}, 8)):
        portal.large, portal.asked = offered, []
        acc, _, total, error = portal_rows.read_table(
            {"access_method": "arcgis"}, tables[0], columns["main"], None, None, 2026)
        assert (acc.total_rows, total, error, len(portal.asked)) == (130, 130, None, pages)


def test_dates_in_words_and_old_encodings_are_read(tmp_path, portal):
    live, folder = tmp_path / "us_311.db", tmp_path / "parquet_311"
    folder.mkdir()
    conn = db.connect(live)
    url = _add_feed(conn, folder, portal, "city_0000001", held=None, listed=[
        {**r, "opened": f"December {1 + i % 28}, {2025 + i % 2} at 11:46 PM"}
        for i, r in enumerate(_rows(range(80)))])
    portal.layers[url] = (("sr_number", "opened", "complaint_type"), portal.layers[url][1])
    address = "https://x.gov/files/requests.csv"
    portal.files[address] = "id,opened,topic\r\n".encode() + b"".join(
        f"{i},7/{1 + i % 28}/2026,Driver\u2019s License\r\n".encode("cp1252")
        for i in range(30))
    _add_feed(conn, folder, portal, "city_0000002", held=None, listed=[])
    conn.execute(
        "UPDATE source_tables_311 SET table_url = ?, format = 'csv' "
        "WHERE source_id = 'city_0000002'", (address,))
    conn.commit()
    conn.close()
    out = refresh.run_refresh(tmp_path / "none.db", live, folder, now=DEC)
    assert out["problems"] == {}
    _, table = _archive(live, "city_0000001")
    assert table.num_rows == 40 and all("2026" in d for d in table["opened"].to_pylist())
    _, table = _archive(live, "city_0000002")
    assert set(table["topic"].to_pylist()) == {"Driver\u2019s License"}


def test_lines_of_a_csv_file_may_end_in_any_way():
    parts = (b"id,topic\r", b"\n1,Trash\r2,", b"Noise\n3,Ice\r")
    lines = portal_rows._csv_lines(  # pylint: disable=protected-access
        SimpleNamespace(iter_bytes=lambda: iter(parts)))
    assert list(lines) == ["id,topic", "1,Trash", "2,Noise", "3,Ice"]


def test_a_busy_portal_is_asked_again_and_its_last_answer_is_reported(monkeypatch):
    monkeypatch.setattr(portal_rows.time, "sleep", lambda _s: None)
    table = {"table_url": "https://x.gov/api/views/abcd-1234.json", "year_label": "all"}
    fields = [{"raw_name": n, "raw_type": "text", "canonical_field": c}
              for n, c in (("id", "request_id"), ("opened", "created_at"))]

    def _read(count_answers, page_answers):
        left = {".json": list(count_answers), ".csv": list(page_answers)}

        def _answer(request):
            kind = f".{request.url.path.rsplit('.', 1)[1]}"
            status = left[kind].pop(0)
            text = '[{"count": "30"}]' if kind == ".json" else (
                "id,opened\n" + "1,2026-03-04\n" * 30)
            return httpx.Response(status, text=text if status == 200 else "busy")

        monkeypatch.setattr(httpx, "Client", lambda **_kw: real(
            transport=httpx.MockTransport(_answer)))
        acc, _, _, err = portal_rows.read_table(
            {"access_method": "x"}, {**table, "format": "socrata"}, fields, None, None, 2026)
        return acc.total_rows, err

    real = httpx.Client
    assert _read([429, 200], [503, 429, 200]) == (30, None)
    assert _read([200], [504] * 3) == (0, "HTTPError: HTTP 504 after 0 rows")
    assert _read([429] * 3, []) == (0, "no answer to a row count")


def test_a_year_label_counts_only_when_the_table_is_limited_to_it():
    for name, url, finished in (
        ("311 Requests 2026", "https://x.gov/311_2026/FeatureServer/0", "2026"),
        ("311 Requests 2026", "https://x.gov/311_current/FeatureServer/0", ""),
        ("Tickets", "https://x.gov/Report/MapServer/0", ""),
        ("311 Data", "https://x.org/5202679a-d243-402e-b82a-63189995a942/data.csv", ""),
    ):
        assert year_files.finished_year(
            {"year_label": "2026", "table_name": name, "table_url": url}) == finished
    parts = year_files.tables_for_year("city_0666000", 2026, [
        {"table_url": f"https://x.org/requests_{part}_datasd.csv", "table_key": part}
        for part in ("open", "closed_2025", "closed_2026")])
    assert [p["table_key"] for p in parts] == ["closed_2026", "open"]


def test_a_new_yearly_table_is_found_next_to_the_old_one(portal):
    def _table(url, name):
        portal.layers[url] = (NAMES, _rows(range(30), year=2027))
        return {"table_key": "2026_x", "year_label": "2026", "format": "arcgis",
                "table_name": name, "table_url": url.replace("2027", "2026")}

    def _found(tables, year):
        with httpx.Client() as client:
            got = schema_harvest._same_table_next_year(  # pylint: disable=protected-access
                client, {"source_id": "city_1"}, tables, year)
        return [(meta["table_key"], meta["table_url"]) for meta, _ in got]

    tables = [_table("https://gis.test/Requests_2027/FeatureServer/0", "Requests 2026")]
    assert _found(tables, 2027) == [
        ("2027_found", "https://gis.test/Requests_2027/FeatureServer/0")]
    assert not _found(tables, 2028)

    # One zip file holds a CSV per year; the part after "#" names the CSV.
    packed = io.BytesIO()
    with zipfile.ZipFile(packed, "w") as zf:
        for year in (2026, 2027):
            zf.writestr(f"{year}.csv", f"SRID,CREATED_DATE,REQUEST_TYPE\n1,{year}-01-02,Pothole\n"
                                       f"2,{year}-01-03,Trash\n3,{year}-01-04,Trash\n")
    portal.files["https://x.org/csb.zip"] = packed.getvalue()
    tables = [{"table_key": "zip_2026", "year_label": "2026", "format": "csv_zip",
               "table_name": "2026.csv", "table_url": "https://x.org/csb.zip#2026.csv"}]
    assert _found(tables, 2027) == [("2027_found", "https://x.org/csb.zip#2027.csv")]
    assert not _found(tables, 2028)


def test_older_files_keep_their_columns_when_a_publisher_renames_one(tmp_path):
    conn = db.connect(tmp_path / "us_311.db")
    portal = FakePortal({})
    _add_feed(conn, tmp_path, portal, "city_0000001", held=_rows(range(3)), listed=[])
    new = [{"raw_name": n} for n in ("sr_number", "opened", "status", "complaint_type")]
    schema_harvest._keep_archived_columns(  # pylint: disable=protected-access
        conn, "city_0000001", "main", {f["raw_name"] for f in new})
    db.replace_table_fields(conn, "city_0000001", "main", "current", new)
    key = conn.execute("SELECT table_key FROM archives_311").fetchone()[0]
    assert key.startswith("main_until_")
    fields = [dict(r) for r in conn.execute(
        "SELECT * FROM schema_fields_311 WHERE table_key = ?", (key,))]
    batch = next(export_rows.iter_normalized_batches(
        tmp_path / "city_0000001_2026.parquet", fields, "1", "A", "OH", 2026))
    assert batch["created_at"][0] == "2026-01-10T08:00:00"
    assert json.loads(fields[0]["sample_values_json"]) == ["x"]
    conn.close()


def test_a_year_is_final_only_90_days_after_it_ended():
    acc = metrics.MetricsAccumulator(
        [{"raw_name": "created_date", "canonical_field": "created_at"}])
    acc.add_rows(_rows(range(36)))
    assert [year_files.is_whole_year(acc, day) for day in (
        "2026-12-31", "2027-01-05T05:00:00+00:00", "2027-04-05T05:00:00+00:00",
    )] == [0, 0, 1]


def test_parquet_downloads_start_before_every_year_is_read(tmp_path):
    writer = metrics.ParquetStreamWriter(tmp_path / "a.parquet", NAMES)
    writer.write_rows(_rows(range(5)))
    writer.close()
    spec = {"parquet_path": tmp_path / "a.parquet", "fields": [
        {"raw_name": "sr_number", "canonical_field": "request_id"}],
        "place_geoid": "3918000", "city": "Columbus", "state": "OH", "year": 2026}
    stream = export_rows.stream_parquet(
        [spec, {**spec, "year": 2027, "parquet_path": tmp_path / "missing.parquet"}])
    assert next(stream).startswith(b"PAR1")
    with pytest.raises(FileNotFoundError):
        next(stream)
    whole = tmp_path / "whole.parquet"
    whole.write_bytes(b"".join(export_rows.stream_parquet([spec, {**spec, "year": 2027}])))
    table = metrics.pq.read_table(whole)
    assert table["dataset_year"].to_pylist() == [2026] * 5 + [2027] * 5
    assert table.schema.metadata[b"dataset_year"] == b"2026,2027"


def _entry(name, state, geoid, url="https://gis.test/a/FeatureServer/0", **more):
    return {
        "source_id": f"city_{geoid}", "jurisdiction": name, "state": state,
        "place_geoid": geoid, "county_fips": None, "access_method": "arcgis",
        "dataset_scope": "comprehensive_active", "dataset_name": "Requests",
        "dataset_url": url, "tables": [{"key": "main", "year": "current", "name": "Requests",
                                        "url": url, "kind": "arcgis"}], **more}


def test_the_command_saves_clean_files(tmp_path, portal, monkeypatch, capsys):
    url = "https://gis.test/oh/FeatureServer/0"
    portal.layers[url] = (NAMES, _rows(range(60)) + _rows(range(60, 100), year=2025))
    monkeypatch.setattr(schema_harvest, "load_catalog", lambda: [
        _entry("Springfield (balance)", "OH", "3974118", url, dataset_scope="partial_subset")])

    assert cli.main(["fetch", "springfield oh", "--year", "2026", "--folder", f"{tmp_path}/a"]) == 0
    text = (tmp_path / "a/springfield_oh_311_2026.csv").read_text(encoding="utf-8")
    rows = list(csv.DictReader(io.StringIO(text)))
    assert (tuple(rows[0]), len(rows)) == (export_rows.CANONICAL_ROW_COLUMNS, 60)
    assert "@" not in text
    said = capsys.readouterr().out
    assert "Springfield, OH: saved 60 requests from 2026" in said and "some kinds" in said

    # Several years share one file; a year without requests is named.
    assert cli.main(["fetch", "3974118", "--year", "2024-2026", "--limit", "7",
                     "--format", "parquet", "--folder", f"{tmp_path}/b"]) == 0
    table = metrics.pq.read_table(tmp_path / "b/springfield_oh_311_2025-2026.parquet")
    assert table["dataset_year"].to_pylist() == [2025] * 7 + [2026] * 7
    assert "no requests from 2024" in capsys.readouterr().err

    # One failure is tried again.
    real, calls = normalize.process_source, []

    def _fails_once(*args):
        calls.append(args)
        return real(*args) if len(calls) > 1 else {"status": "error", "error": "HTTP 503"}

    monkeypatch.setattr(normalize, "process_source", _fails_once)
    assert cli.main(["fetch", "Springfield", "--year", "2026", "--folder", f"{tmp_path}/a"]) == 0
    assert len(calls) == 2

    # Nobody knows the year of requests without dates.
    bare = ("sr_number", "status", "complaint_type")
    dated = portal.layers[url]
    portal.layers[url] = (bare, [{n: row[n] for n in bare} for row in _rows(range(30))])
    assert cli.main(["fetch", "Springfield", "--folder", f"{tmp_path}/d"]) == 0
    text = (tmp_path / "d/springfield_oh_311.csv").read_text(encoding="utf-8")
    assert [r["dataset_year"] for r in csv.DictReader(io.StringIO(text))] == [""] * 30
    assert "saved 30 requests (they have no dates)" in capsys.readouterr().out
    portal.layers[url] = dated

    # A server that keeps stopping halfway leaves no file, not even a part of one.
    portal.fails_after[url] = 40
    assert cli.main(["fetch", "Springfield", "--year", "2026", "--folder", f"{tmp_path}/c"]) == 1
    assert "incomplete: 40 of 60 rows" in capsys.readouterr().err
    assert not list((tmp_path / "c").glob("*"))


def test_the_command_finds_places_by_the_names_people_use():
    feeds = [_entry(*x) for x in (
        ("Nashville-Davidson (balance)", "TN", "4752006"), ("St. Louis", "MO", "2965000"),
        ("Kansas City", "MO", "2938000"), ("New York", "NY", "3651000"),
        ("Miami", "FL", "1245000"), ("Miami-Dade County", "FL", "12086"),
        ("Richmond", "CA", "0660620"), ("Richmond", "VA", "5167000"))]
    for asked, found in (
        ("Nashville, TN", "4752006"), ("saint louis", "2965000"), ("New York City, NY", "3651000"),
        ("Miami, FL", "1245000"), ("miami-dade county", "12086"), ("Richmond, VA", "5167000"),
        ("2938000", "2938000"),
    ):
        assert cli.find_feed(asked, feeds)["place_geoid"] == found
    for asked, why in (("Richmond", "Richmond, CA or Richmond, VA"),
                       ("Kansas Cty, MO", "Similar: Kansas City, MO")):
        with pytest.raises(cli.FetchError, match=why):
            cli.find_feed(asked, feeds)


def test_a_feed_is_read_again_and_its_newest_yearly_table_is_found(portal, monkeypatch):
    new = "https://gis.test/Requests_2027/FeatureServer/0"
    portal.layers[new] = (NAMES, _rows(range(30), year=2027))
    old = new.replace("2027", "2026")
    src = _entry("Troy", "OH", "3977504", tables=[
        {"key": "2026", "year": "2026", "name": "Requests 2026", "url": old, "kind": "arcgis"}])
    asked, real = [], schema_harvest.harvest_table

    def _busy_at_first(client, tbl):
        asked.append(tbl["url"])
        if asked.count(old) == 2:
            portal.layers[old] = (NAMES, _rows(range(30)))
        return real(client, tbl)

    monkeypatch.setattr(schema_harvest, "harvest_table", _busy_at_first)
    tables, columns, unread = schema_harvest.read_feed(src, (2027,))
    assert [t["table_url"] for t in tables] == [old, new] and not unread
    assert set(columns) == {"2026", "2027_found"}
