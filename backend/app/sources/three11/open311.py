"""Read a full calendar year of requests from an Open311 GeoReport v2 endpoint."""

import calendar
import time

import httpx

PAUSE_SECONDS = 2.0  # between pages; these are often small municipal servers
MAX_ATTEMPTS = 6


def _get_page(client, url: str, params: dict) -> list:
    """One page of requests; retries 5xx/network errors and waits out rate limits (429)."""
    status = "no response"
    for attempt in range(MAX_ATTEMPTS):
        wait = 2 ** attempt
        try:
            r = client.get(url, params=params)
            status = f"HTTP {r.status_code}"
            if r.status_code == 200:
                return r.json()
            if r.status_code == 429:
                asked = r.headers.get("Retry-After") or ""
                wait = min(int(asked) if asked.isdigit() else 30 * (attempt + 1), 300)
            elif r.status_code < 500:
                break
        except httpx.HTTPError as exc:
            status = type(exc).__name__
        time.sleep(wait)
    raise httpx.HTTPError(f"Open311 {params['start_date'][:7]} page {params['page']}: {status}")


def fetch_year(client, url: str, year: int, max_rows: int = None) -> list:
    """All requests created in `year`, read month by month.

    Servers may cap `page_size` below what was asked (Brookline: 300), so each
    month is read until an empty page rather than until a short one.
    """
    rows, seen = [], set()
    for month in range(1, 13):
        last_day = calendar.monthrange(year, month)[1]
        params = {
            "start_date": f"{year}-{month:02d}-01T00:00:00Z",
            "end_date": f"{year}-{month:02d}-{last_day}T23:59:59Z",
            "page_size": 1000,
            "page": 1,
        }
        while not max_rows or len(rows) < max_rows:
            batch = _get_page(client, url, params)
            if not batch:
                break
            fresh = [it for it in batch if it.get("service_request_id") not in seen]
            if not fresh:
                raise httpx.HTTPError(f"Open311 {year}-{month:02d}: server repeats pages")
            seen.update(it.get("service_request_id") for it in fresh)
            rows.extend(
                it for it in fresh
                if str(it.get("requested_datetime") or "").startswith(str(year))
            )
            params["page"] += 1
            time.sleep(PAUSE_SECONDS)
    return rows[:max_rows] if max_rows else rows
