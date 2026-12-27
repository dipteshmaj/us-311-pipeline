"""
Find which clock each place uses in `created_at`: its local time or UTC.

    python scripts/request_clocks.py downloads/*.parquet > request_clocks.csv

Cities publish either one, sometimes with a wrong label, and a few change over
time. Few people report a pothole at 3 in the morning, so the hours of the
requests give the clock away: the script compares them with the usual day of
ten cities that publish local times, read once as local time and once as UTC.

It skips dates without a time, full hours (many of them stand for a date), and
requests of city crews and other systems, which often arrive in nightly batches.
"""

# pylint: disable=no-member  # pyarrow.compute builds its functions at import

from collections import defaultdict
import csv
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# Percent of requests per local hour, from midnight on: the mean of New York,
# Boston, Chicago, San Francisco, Austin, New Orleans, Kansas City (MO),
# Seattle, Dallas and Oakland.
USUAL_DAY = np.log([
    1.1, 0.7, 0.6, 0.5, 0.5, 0.8, 2.0, 4.3, 7.4, 8.2, 8.3, 7.9,
    7.4, 7.3, 7.1, 7.0, 6.5, 5.3, 4.4, 3.6, 3.0, 2.6, 2.1, 1.5,
])
# Hours that UTC is ahead in winter; the one hour less in summer matters little.
UTC_AHEAD = {
    5: "CT DC DE FL GA IN KY MA MD ME MI NC NH NJ NY OH PA RI SC VA VT WV",
    6: "AL AR IA IL KS LA MN MO MS ND NE OK SD TN TX WI",
    7: "AZ CO ID MT NM UT WY",
    8: "CA NV OR WA",
    9: "AK",
    10: "HI",
}
# Chattanooga and El Paso keep another time than most of their state.
OTHER_AHEAD = {"4714000": 5, "4824000": 7}

TOO_FEW = 100
SHORTEST_PERIOD = 1000


def count_hours(paths: list) -> dict:
    """Requests per place, month and hour of the day."""
    places = defaultdict(lambda: defaultdict(lambda: np.zeros(24)))
    for path in paths:
        for batch in pq.ParquetFile(path).iter_batches(
                columns=["place_geoid", "city", "state", "created_at",
                         "canonical_channel"]):
            rows = pa.table(batch)
            made, channel = rows["created_at"], rows["canonical_channel"]
            rows = rows.filter(pc.and_(
                pc.or_(pc.is_null(channel),
                       pc.is_in(channel, pa.array(["phone", "digital"]))),
                pc.and_(
                    pc.greater(pc.utf8_length(made), 10),
                    pc.not_equal(pc.utf8_slice_codeunits(made, 13, 19), ":00:00"))))
            made = rows["created_at"]
            counts = pa.table({
                "place_geoid": rows["place_geoid"], "city": rows["city"],
                "state": rows["state"],
                "month": pc.utf8_slice_codeunits(made, 0, 7),
                "hour": pc.utf8_slice_codeunits(made, 11, 13),
            }).group_by(["place_geoid", "city", "state", "month", "hour"])
            for row in counts.aggregate([([], "count_all")]).to_pylist():
                place = (row["state"], row["city"], row["place_geoid"])
                places[place][row["month"]][int(row["hour"])] += row["count_all"]
    return places


def clock_of(hours: np.ndarray, utc_ahead: int) -> str:
    """The clock that explains the hours; logs give the quiet hours a say."""
    if not hours[13:].any():
        return "12-hour"
    seen = np.log(hours + 1)
    local = np.corrcoef(seen, USUAL_DAY)[0, 1]
    utc = np.corrcoef(seen, np.roll(USUAL_DAY, utc_ahead))[0, 1]
    if max(local, utc) < 0.6 or abs(local - utc) < 0.1:
        return "unclear"
    return "local" if local > utc else "UTC"


def split_months(months: dict) -> list:
    """Periods of one year or less with enough requests to tell the clock."""
    periods = []
    for month in sorted(months):
        if (periods and periods[-1][0][:4] == month[:4]
                and periods[-1][2].sum() < SHORTEST_PERIOD):
            periods[-1] = [periods[-1][0], month, periods[-1][2] + months[month]]
        else:
            periods.append([month, month, months[month]])
    return [p for p in periods if p[2].sum() >= TOO_FEW]


def find_clocks(months: dict, utc_ahead: int) -> list:
    """First month, last month, requests and clock, while the clock stays."""
    found = []
    for first, last, hours in split_months(months):
        clock, requests = clock_of(hours, utc_ahead), int(hours.sum())
        if found and found[-1][3] == clock:
            found[-1][1:3] = last, found[-1][2] + requests
        else:
            found.append([first, last, requests, clock])
    return found


def main() -> None:
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    ahead = {state: hours for hours, states in UTC_AHEAD.items()
             for state in states.split()}
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(["state", "place", "place_geoid", "first_month", "last_month",
                  "requests_compared", "clock"])
    for (state, city, geoid), months in sorted(count_hours(sys.argv[1:]).items()):
        for period in find_clocks(months, OTHER_AHEAD.get(geoid, ahead[state])):
            out.writerow([state, city, geoid, *period])


if __name__ == "__main__":
    main()
