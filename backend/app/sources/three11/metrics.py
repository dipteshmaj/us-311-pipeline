"""
Streaming metrics, per-column empirical profiler, and Zstandard Parquet writer
for US 311 datasets.

Designed to run in bounded memory (O(1) per row) across multi-million-row
municipal tables while preserving 100% of raw columns in Parquet archives and
computing both cross-city normalized metrics and city-unique column profiles.
"""

import array
from collections import Counter
from datetime import datetime, timezone
import logging
from pathlib import Path
import random
import re
import statistics

from . import canonical, private_rules

logger = logging.getLogger(__name__)

try:
    import numpy as _np
except ImportError:  # pragma: no cover
    _np = None

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:  # pragma: no cover - optional when only running schema tests
    pa = None
    pq = None

CLOSED_RE = re.compile(
    r"(closed|clos-?no|complete|resolved|done|fixed|archived|cancel|duplicat|"
    r"finish|addressed|fulfilled|void|abat|cleared|no\s*action)",
    re.I,
)
OPEN_RE = re.compile(
    r"(open|new|in\s*progress|in\s*process|inprog|\bip\b|pending|assigned|"
    r"acknowledged|submitted|reported|routed|inspected|active|referred|"
    r"received|hold|reopen|started|scheduled|work\s*order|"
    r"under\s*review|investigat)",
    re.I,
)
DIGITAL_CHANNEL_RE = re.compile(
    r"(app|mobile|web|online|internet|portal|iphone|android|seeclickfix|"
    r"self.?service|spot|citizen|twitter|social|email|e-mail|chat|sms|text|"
    r"api|open311|kiosk|public\s*stuff|qalert|govoutreach|digital|widget)",
    re.I,
)
PHONE_CHANNEL_RE = re.compile(
    r"(phone|call|voice|tele|311\s*call|operator|csr|agent|walk.?in|"
    r"in.?person|mail|letter|fax|counter|desk|constituent|city\s*hall)",
    re.I,
)
INTERNAL_CHANNEL_RE = re.compile(
    r"(staff|internal|employee|field|crew|radio|dispatch|mayor|council|"
    r"proactive|inspector|work\s*order|department|admin|system|generated|"
    r"driver\s*self)",
    re.I,
)
ONTIME_RE = re.compile(r"^(on\s*time|ontime|yes|true|1|met|within|y)$", re.I)
OVERDUE_RE = re.compile(r"^(overdue|late|no|false|0|missed|exceeded|n)$", re.I)
ZIP5_RE = re.compile(r"^\s*(\d{5})(?:-\d{4})?\s*$")
NUM_RE = re.compile(r"^-?\d+(?:\.\d+)?$")

# Preference lists when a table has multiple columns for one canonical slot.
SLOT_PREFERENCE = {
    "request_id": (
        "sr_number", "service_request_id", "request_id", "case_id",
        "case_number", "ticket_id", "unique_key", "service_request_number",
        "sr_id", "incident_id", "id",
    ),
    "created_at": (
        "created_date", "created_at", "open_dt", "requested_datetime",
        "date_created", "sr_created_date", "open_date", "opened",
        "datetimeinit", "createddate", "date_opened", "received_date",
    ),
    "closed_at": (
        "closed_date", "closed_at", "closed_dt", "close_date", "date_closed",
        "closeddate", "datetimeclosed", "resolved_at", "completed_date",
        "resolution_date",
    ),
    "category": (
        "complaint_type", "service_name", "servicecodedescription", "sr_type",
        "case_type", "user_record_type", "service_type", "request_type",
        "request_type_name", "category", "issue_type", "summary",
        "case_title", "type_of_service_request",
        "topic", "problem", "probtype", "call_type_description", "typename",
        "webintakeservicerequests", "title", "type", "reason",
    ),
    "status": (
        "user_record_status", "status", "case_status", "sr_status",
        "request_status",
        "serviceorderstatus", "servicerequeststatusname", "status_name",
        "statusdesc", "current_status", "status_description", "open_closed",
    ),
    "latitude": ("latitude", "lat", "sr_latitude", "point_y", "y_coord", "y"),
    "longitude": (
        "longitude", "lon", "lng", "long", "sr_longitude", "point_x",
        "x_coord", "x",
    ),
    "zip_code": (
        "incident_zip", "zip_code", "zip", "zipcode", "postal_code",
    ),
    "channel": (
        "open_data_channel_type", "source", "method_received", "channel",
        "origin", "intake_method", "report_source", "request_origin",
    ),
    "agency": (
        "agency_name", "agency", "department", "department_name",
        "owner_department", "responsible_agency", "division",
    ),
    "photo_url": (
        "media_url", "photo_url", "image_url", "photo", "image",
        "attachment_url", "has_photo",
    ),
}

# Human-readable labels for the 14 canonical 311 categories.
CANONICAL_CATEGORY_LABELS = {
    "streets_potholes": "Streets, Potholes & Sidewalks",
    "trash_sanitation": "Trash, Dumping & Sanitation",
    "parking_vehicles": "Parking & Abandoned Vehicles",
    "streetlights_signals": "Streetlights, Signals & Signs",
    "housing_buildings": "Housing, Heat & Code Enforcement",
    "noise": "Noise Complaints",
    "trees_parks": "Trees, Weeds & Parks",
    "graffiti_vandalism": "Graffiti & Vandalism",
    "water_sewer_drainage": "Water, Sewer & Drainage",
    "animals_pests": "Animals, Rodents & Pests",
    "homelessness_encampments": "Homelessness & Encampments",
    "snow_weather": "Snow, Ice & Weather",
    "utilities_public_safety": "Utilities & Public Safety",
    "general_inquiry": "General Inquiries & Other Services",
}

DATE_FORMATS = (
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%d",
    "%m/%d/%Y %I:%M:%S %p",
    "%m/%d/%Y %I:%M %p",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%Y %H:%M",
    "%m/%d/%Y",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d",
    "%m-%d-%Y %H:%M:%S",
    "%m-%d-%Y",
    "%m/%d/%Y - %I:%M%p",
    "%b %d %Y %I:%M%p",
    "%m/%d/%Y, %I:%M:%S %p",
    "%B %d, %Y at %I:%M %p",
)

# Unbounded exact duration quantile storage using compact array('d')
# (~8 bytes/float -> ~29 MB for NYC's 3.66M rows; zero reservoir variance).
RESERVOIR_LIMIT = None
DISTINCT_CAP = 10_000
COUNTER_PRUNE_AT = 20_000
NUM_RESERVOIR_LIMIT = 5_000


def parse_timestamp(val):
    """Parse common municipal timestamp strings or epoch ms/s into naive UTC."""
    result = None
    if isinstance(val, datetime):
        result = (
            val.astimezone(timezone.utc).replace(tzinfo=None)
            if val.tzinfo is not None else val
        )
    elif isinstance(val, (int, float)):
        num = float(val) / 1000.0 if float(val) > 1e11 else float(val)
        if 6e8 <= num <= 2.5e9:
            result = datetime.fromtimestamp(num, tz=timezone.utc).replace(
                tzinfo=None
            )
    elif val is not None:
        text = " ".join(str(val).split())
        if re.match(r"^\d{10,13}(?:\.0)?$", text):
            return parse_timestamp(float(text))
        # Offsets may be two digits ("19:29:43+00"), so only strip one that
        # follows a time; "2025-01-14" must keep its day.
        cleaned = re.sub(
            r"(?:Z|(?<=:\d\d)\s*[+-]\d{2}(?::?\d{2})?)$", "",
            re.sub(r"\.\d+", "", text),
        ).strip()
        for fmt in DATE_FORMATS:
            try:
                dt = datetime.strptime(cleaned, fmt)
                if 1990 <= dt.year <= 2030:
                    result = dt
                    break
            except ValueError:
                continue
    return result


def days_between(created_dt, closed_dt) -> float:
    """
    Days from creation to closing. Some cities publish closing dates without a
    time; one that falls on the creation day is a same-day closure, not a
    negative duration.
    """
    delta = (closed_dt - created_dt).total_seconds() / 86400.0
    if delta < 0.0 and closed_dt == datetime.combine(
        created_dt.date(), datetime.min.time()
    ):
        return 0.0
    return delta


def parse_float(val):
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return float(val)
    text = str(val).strip()
    if text and NUM_RE.match(text):
        return float(text)
    return None


def is_valid_us_coord(lat, lon) -> bool:
    if lat is None or lon is None:
        return False
    return 17.0 <= lat <= 72.0 and -180.0 <= lon <= -64.0


def classify_status(val):
    text = str(val or "").strip()
    if not text:
        return None
    if CLOSED_RE.search(text):
        return "closed"
    if OPEN_RE.search(text):
        return "open"
    return None


def classify_channel(val):
    text = str(val or "").strip()
    if not text:
        return None
    if INTERNAL_CHANNEL_RE.search(text):
        return "internal"
    if DIGITAL_CHANNEL_RE.search(text):
        return "digital"
    if PHONE_CHANNEL_RE.search(text):
        return "phone"
    return "other"


def choose_canonical_columns(fields: list) -> dict:
    """Pick the single best raw column per canonical semantic slot."""
    by_slot = {}
    has_arcgis_edit_meta = False
    for f in fields:
        tok = canonical.normalize_token(f["raw_name"])
        if tok in (
            "created_user", "last_edited_user", "last_edited_date",
            "creator", "editor", "editdate", "edit_date",
        ):
            has_arcgis_edit_meta = True
        slot = f.get("canonical_field")
        if slot:
            by_slot.setdefault(slot, []).append(f)

    chosen = {}
    for slot, candidates in by_slot.items():
        if slot == "created_at" and has_arcgis_edit_meta:
            # Quarantine ArcGIS editor-tracking upload timestamps so a layer
            # whose sole created_at candidate is batch-upload metadata never
            # computes bogus durations or periods.
            candidates = [
                c for c in candidates
                if canonical.normalize_token(c["raw_name"]) not in (
                    "created_date", "creationdate",
                )
            ]
            if not candidates:
                continue
        if len(candidates) == 1:
            chosen[slot] = candidates[0]["raw_name"]
            continue
        prefs = SLOT_PREFERENCE.get(slot, ())
        # "Created_at_local_Converted" and its closing twin share one clock.
        converted = slot in ("created_at", "closed_at") and any(
            c["raw_name"].lower().endswith("_converted") for c in candidates
        )

        def _score(item, pref_list=prefs, slot_name=slot, one_clock=converted):
            tok = canonical.normalize_token(item["raw_name"])
            rtype = (item.get("raw_type") or "").lower()
            is_num_cat = (
                slot_name == "category"
                and any(t in rtype for t in ("int", "double", "float", "number"))
            )
            is_legacy_id = (
                slot_name == "request_id"
                and ("legacy" in tok or "parent" in tok)
            )
            is_other_clock = one_clock and not tok.endswith("_converted")
            pen = 1 if (is_num_cat or is_legacy_id or is_other_clock) else 0
            if tok in pref_list:
                return (pen, 0, pref_list.index(tok), item.get("field_index", 0))
            return (pen, 1, len(tok), item.get("field_index", 0))

        candidates.sort(key=_score)
        chosen[slot] = candidates[0]["raw_name"]
    return chosen


class ColumnProfiler:  # pylint: disable=too-many-instance-attributes
    """Bounded-memory empirical profiler for one raw municipal column."""

    def __init__(self, raw_name: str, canonical_field=None):
        self.raw_name = raw_name
        self.canonical_field = canonical_field
        self.non_null = 0
        self.distinct_set = set()
        self.distinct_capped = False
        self.counts = Counter()
        self.high_card = False
        self.num_count = 0
        self.num_sum = 0.0
        self.num_min = None
        self.num_max = None
        self.num_samples = []
        self._rng = random.Random(hash(raw_name) & 0xFFFFFFFF)

    def observe(self, val) -> None:
        if val is None:
            return
        text = str(val).strip()
        if not text:
            return
        self.non_null += 1
        short = text[:120]
        if not self.distinct_capped:
            self.distinct_set.add(short)
            if len(self.distinct_set) > DISTINCT_CAP:
                self.distinct_capped = True
                self.distinct_set.clear()
        if not self.high_card:
            self.counts[short] += 1
            if len(self.counts) > COUNTER_PRUNE_AT:
                # Keep top 500 entries; stop tracking ultra-high-card IDs.
                self.counts = Counter(dict(self.counts.most_common(500)))
                if self.counts.most_common(1)[0][1] <= 3:
                    self.high_card = True
        num = parse_float(val)
        if num is not None:
            self.num_count += 1
            self.num_sum += num
            if self.num_min is None or num < self.num_min:
                self.num_min = num
            if self.num_max is None or num > self.num_max:
                self.num_max = num
            if len(self.num_samples) < NUM_RESERVOIR_LIMIT:
                self.num_samples.append(num)
            else:
                idx = self._rng.randint(0, self.num_count - 1)
                if idx < NUM_RESERVOIR_LIMIT:
                    self.num_samples[idx] = num

    def to_dict(self, total_rows: int, hidden: bool = False) -> dict:
        top_vals = []
        if not self.high_card and self.non_null and not hidden:
            for val, cnt in self.counts.most_common(5):
                top_vals.append({
                    "value": val,
                    "count": cnt,
                    "pct": round(cnt / self.non_null * 100.0, 2),
                })
        num_stats = None
        skip_num = self.canonical_field in (
            "request_id", "gis_object_id", "zip_code", "parcel_id",
            "latitude", "longitude",
        )
        if (
            not skip_num
            and self.non_null > 0
            and self.num_count >= self.non_null * 0.9
            and self.num_samples
        ):
            num_stats = {
                "min": round(self.num_min, 3),
                "median": round(statistics.median(self.num_samples), 3),
                "mean": round(self.num_sum / self.num_count, 3),
                "max": round(self.num_max, 3),
            }
        return {
            "raw_name": self.raw_name,
            "canonical_field": self.canonical_field,
            "non_null_count": self.non_null,
            "total_rows": total_rows,
            "non_null_rate": (
                round(self.non_null / total_rows, 4) if total_rows else None
            ),
            "distinct_count": (
                DISTINCT_CAP if self.distinct_capped
                else len(self.distinct_set)
            ),
            "distinct_capped": self.distinct_capped,
            "top_values": top_vals if top_vals else None,
            "numeric_stats": num_stats,
        }


class MetricsAccumulator:  # pylint: disable=too-many-instance-attributes
    """Single-pass streaming aggregator for common + unique 311 attributes."""

    def __init__(self, fields: list):
        self.slots = choose_canonical_columns(fields)
        self.profilers = {
            f["raw_name"]: ColumnProfiler(
                f["raw_name"], f.get("canonical_field")
            )
            for f in fields
        }
        self.total_rows = 0
        self.status_closed = 0
        self.status_known = 0
        self.days_samples = array.array("d")
        self.days_seen = 0
        self.closed_30d = 0
        self.closed_90d = 0
        self.created_valid = 0
        self.dated_pairs = 0
        self.closed_before_created = 0
        self.geocoded_count = 0
        self.zip_count = 0
        self.photo_count = 0
        self.sla_ontime = 0
        self.sla_known = 0
        self.channel_counts = Counter()
        self.channel_digital = 0
        self.channel_known = 0
        self.channel_internal = 0
        self.raw_categories = Counter()
        self.canonical_categories = Counter()
        self.year_counts = Counter()
        self.month_counts = Counter()
        self._rng = random.Random(42)

    def _add_days_sample(self, days: float) -> None:
        self.days_seen += 1
        if RESERVOIR_LIMIT is None or len(self.days_samples) < RESERVOIR_LIMIT:
            self.days_samples.append(days)
        else:
            idx = self._rng.randint(0, self.days_seen - 1)
            if idx < RESERVOIR_LIMIT:
                self.days_samples[idx] = days

    def _observe_row_metrics(self, row: dict) -> None:
        s = self.slots
        # Status first so precomputed days_open only applies to closed tickets.
        st = classify_status(row.get(s["status"])) if "status" in s else None
        if st is not None:
            self.status_known += 1
            if st == "closed":
                self.status_closed += 1

        # Timestamps & resolution duration (verified closed only).
        created_dt = (
            parse_timestamp(row.get(s["created_at"]))
            if "created_at" in s else None
        )
        if created_dt is not None:
            self.year_counts[created_dt.year] += 1
            self.month_counts[(created_dt.year, created_dt.month)] += 1
            self.created_valid += 1
        closed_dt = (
            parse_timestamp(row.get(s["closed_at"]))
            if "closed_at" in s else None
        )
        if created_dt is not None and closed_dt is not None:
            delta = days_between(created_dt, closed_dt)
            self.dated_pairs += 1
            self.closed_before_created += delta < 0.0
            if 0.0 <= delta <= 3650.0:
                self._add_days_sample(delta)
                if delta <= 30.0:
                    self.closed_30d += 1
                if delta <= 90.0:
                    self.closed_90d += 1
        elif "days_open" in s and st != "open":
            dval = parse_float(row.get(s["days_open"]))
            if dval is not None and 0.0 <= dval <= 3650.0:
                self._add_days_sample(dval)
                if dval <= 30.0:
                    self.closed_30d += 1
                if dval <= 90.0:
                    self.closed_90d += 1

        # SLA on-time (prefer explicit boolean outcome; fall back to due_at)
        raw_sla = (
            str(row.get(s["sla_ontime"]) or "").strip()
            if "sla_ontime" in s else ""
        )
        if raw_sla:
            if ONTIME_RE.match(raw_sla):
                self.sla_known += 1
                self.sla_ontime += 1
            elif OVERDUE_RE.match(raw_sla):
                self.sla_known += 1
        elif "due_at" in s and closed_dt is not None:
            due_dt = parse_timestamp(row.get(s["due_at"]))
            if due_dt is not None:
                self.sla_known += 1
                if closed_dt <= due_dt:
                    self.sla_ontime += 1

        # Coordinates / geocoding
        lat = parse_float(
            row.get(s["latitude"]) if "latitude" in s else row.get("_geom_lat")
        )
        lon = parse_float(
            row.get(s["longitude"]) if "longitude" in s
            else row.get("_geom_lon")
        )
        if is_valid_us_coord(lat, lon):
            self.geocoded_count += 1
        elif "geometry" in s and row.get(s["geometry"]):
            gtxt = str(row.get(s["geometry"]))
            if any(ch.isdigit() for ch in gtxt) and "(0, 0)" not in gtxt:
                self.geocoded_count += 1

        # ZIP & Photo
        if "zip_code" in s and ZIP5_RE.match(str(row.get(s["zip_code"]) or "")):
            self.zip_count += 1
        if "photo_url" in s:
            pval = str(row.get(s["photo_url"]) or "").strip().lower()
            if pval and pval not in ("false", "0", "no", "none", "null", "n"):
                self.photo_count += 1

        # Intake channel (3-way: resident digital vs resident non-digital vs internal)
        if "channel" in s:
            ch = str(row.get(s["channel"]) or "").strip()
            if ch:
                self.channel_counts[ch[:80]] += 1
                cls = classify_channel(ch)
                if cls == "internal":
                    self.channel_internal += 1
                elif cls in ("digital", "phone"):
                    self.channel_known += 1
                    if cls == "digital":
                        self.channel_digital += 1

        # Category taxonomy
        if "category" in s:
            cat = str(row.get(s["category"]) or "").strip()
            if cat:
                self.raw_categories[cat[:150]] += 1
                self.canonical_categories[canonical.normalize_category(cat)] += 1

    def add_rows(self, rows: list) -> None:
        for row in rows:
            self.total_rows += 1
            self._observe_row_metrics(row)
            for col_name, profiler in self.profilers.items():
                if col_name in row:
                    profiler.observe(row[col_name])

    def modal_year(self, fallback: int = 2025) -> int:
        if not self.year_counts:
            return fallback
        return self.year_counts.most_common(1)[0][0]

    def finalize(self, place_geoid: str, source_url: str,
                 population=None, exact_total_rows=None) -> tuple:
        """Return (metrics_rows, category_rows, field_profile_rows)."""
        n = self.total_rows
        total_for_rate = exact_total_rows or n
        metrics = []

        def _add(key, label, val_num=None, val_text=None, unit=None,
                 sample_n=None, scope="common"):
            metrics.append({
                "place_geoid": place_geoid,
                "metric_key": key,
                "metric_scope": scope,
                "metric_label": label,
                "value_num": (
                    round(float(val_num), 3) if val_num is not None else None
                ),
                "value_text": val_text,
                "unit": unit,
                "sample_n": sample_n if sample_n is not None else n,
                "source_url": source_url,
            })

        if total_for_rate > 0:
            _add("total_requests", "Total 311 service requests",
                 total_for_rate, unit="count", sample_n=total_for_rate)
            if population and population > 0:
                _add(
                    "requests_per_1k",
                    "311 requests per 1,000 residents",
                    total_for_rate / population * 1000.0,
                    unit="per_1k",
                    sample_n=total_for_rate,
                )

        if n > 0:
            if self.status_known >= max(10, int(n * 0.5)):
                _add(
                    "pct_closed",
                    "Share of 311 requests closed",
                    self.status_closed / self.status_known * 100.0,
                    unit="percent",
                    sample_n=self.status_known,
                )
            if len(self.days_samples) >= 10:
                cnt = len(self.days_samples)
                p90_idx = min(cnt - 1, int(cnt * 0.9))
                if _np is not None:
                    arr = _np.frombuffer(self.days_samples, dtype=_np.float64)
                    arr.sort()
                    mid = cnt // 2
                    med_v = (
                        float(arr[mid]) if cnt % 2 == 1
                        else float(arr[mid - 1] + arr[mid]) * 0.5
                    )
                    p90_v = float(arr[p90_idx])
                    mean_v = float(arr.mean())
                else:
                    ordered = sorted(self.days_samples)
                    med_v = statistics.median(ordered)
                    p90_v = ordered[p90_idx]
                    mean_v = sum(ordered) / cnt
                _add(
                    "median_days_to_close",
                    "Median days to close a 311 request",
                    med_v,
                    unit="days",
                    sample_n=self.days_seen,
                )
                _add(
                    "p90_days_to_close",
                    "90th-percentile days to close a 311 request",
                    p90_v,
                    unit="days",
                    sample_n=self.days_seen,
                )
                _add(
                    "mean_days_to_close",
                    "Mean days to close a 311 request",
                    mean_v,
                    unit="days",
                    sample_n=self.days_seen,
                )
                if self.created_valid >= 10:
                    _add(
                        "pct_closed_30d",
                        "Share closed within 30 calendar days",
                        self.closed_30d / self.created_valid * 100.0,
                        unit="percent",
                        sample_n=self.created_valid,
                    )
                    _add(
                        "pct_closed_90d",
                        "Share closed within 90 calendar days",
                        self.closed_90d / self.created_valid * 100.0,
                        unit="percent",
                        sample_n=self.created_valid,
                    )
            if self.month_counts:
                # Calendar months populated in the modal/target year, and how
                # much of that year its three busiest months hold. A feed that
                # started, stopped or purges old rows mid-year is lopsided.
                target_yr = self.modal_year()
                in_year = sorted(
                    (k for (y, _), k in self.month_counts.items()
                     if y == target_yr), reverse=True,
                )
                _add(
                    "months_covered",
                    "Distinct calendar months populated in target year",
                    len(in_year),
                    unit="months",
                    sample_n=self.created_valid,
                    scope="provenance",
                )
                _add(
                    "top3_month_share",
                    "Share of the year's requests in its three busiest months",
                    sum(in_year[:3]) / sum(in_year) * 100.0,
                    unit="percent",
                    sample_n=sum(in_year),
                    scope="provenance",
                )
            if self.dated_pairs >= 10:
                _add(
                    "pct_closed_before_created",
                    "Share of closing dates earlier than the creation date",
                    self.closed_before_created / self.dated_pairs * 100.0,
                    unit="percent",
                    sample_n=self.dated_pairs,
                    scope="provenance",
                )
            if self.sla_known >= 10:
                _add(
                    "pct_sla_ontime",
                    "Share closed within SLA target",
                    self.sla_ontime / self.sla_known * 100.0,
                    unit="percent",
                    sample_n=self.sla_known,
                )
            if (
                "latitude" in self.slots
                or "geometry" in self.slots
                or self.geocoded_count > 0
            ):
                _add(
                    "pct_geocoded",
                    "Share of requests with valid coordinates",
                    self.geocoded_count / n * 100.0,
                    unit="percent",
                )
            if "zip_code" in self.slots:
                _add(
                    "pct_with_zip",
                    "Share of requests with a 5-digit ZIP code",
                    self.zip_count / n * 100.0,
                    unit="percent",
                )
            if "photo_url" in self.slots:
                _add(
                    "pct_with_photo",
                    "Share of requests with a resident photo",
                    self.photo_count / n * 100.0,
                    unit="percent",
                )
            if self.channel_counts:
                top_ch, top_ch_n = self.channel_counts.most_common(1)[0]
                ch_tot = sum(self.channel_counts.values())
                _add(
                    "top_channel",
                    "Top intake channel",
                    top_ch_n / ch_tot * 100.0,
                    val_text=top_ch,
                    unit="percent",
                    sample_n=ch_tot,
                )
                if self.channel_known >= 10:
                    _add(
                        "pct_digital_channel",
                        "Share submitted via mobile app or web",
                        self.channel_digital / self.channel_known * 100.0,
                        unit="percent",
                        sample_n=self.channel_known,
                    )

            cat_tot = sum(self.raw_categories.values())
            if cat_tot > 0:
                _add(
                    "distinct_categories",
                    "Distinct raw 311 complaint categories",
                    len(self.raw_categories),
                    unit="count",
                    sample_n=cat_tot,
                )
                top_cat, top_cat_n = self.raw_categories.most_common(1)[0]
                _add(
                    "top_category",
                    "Most frequent raw 311 category",
                    top_cat_n / cat_tot * 100.0,
                    val_text=top_cat,
                    unit="percent",
                    sample_n=cat_tot,
                )
                mapped_n = sum(
                    cnt for k, cnt in self.canonical_categories.items()
                    if k != "other_unclassified"
                )
                _add(
                    "cat_taxonomy_coverage",
                    "Share mapped to the 14 canonical 311 categories",
                    mapped_n / cat_tot * 100.0,
                    unit="percent",
                    sample_n=cat_tot,
                )
                for ckey, clabel in CANONICAL_CATEGORY_LABELS.items():
                    cnt = self.canonical_categories.get(ckey, 0)
                    _add(
                        f"cat_share_{ckey}",
                        f"Share of requests: {clabel}",
                        cnt / cat_tot * 100.0,
                        unit="percent",
                        sample_n=cat_tot,
                    )

        categories = [
            {
                "raw_category": raw_cat,
                "canonical_category": canonical.normalize_category(raw_cat),
                "request_count": cnt,
            }
            for raw_cat, cnt in self.raw_categories.most_common(1000)
        ]
        contacts = contact_columns(self.profilers)
        profiles = [
            p.to_dict(n, name in contacts) for name, p in self.profilers.items()
        ]
        return metrics, categories, profiles


# Unambiguous resident direct-contact PII column tokens (quarantine feed on
# schema presence even if already stripped at ingestion).
PII_FIELD_TOKENS = frozenset({
    "reporter_email", "reporter_phone", "reporter_name",
    "caller_email", "caller_phone", "caller_name",
    "caller_first_name", "caller_last_name", "caller_home_phone",
    "caller_cell_phone", "caller_work_phone",
    "citizen_email", "citizen_phone", "citizen_name",
    "customer_email", "customer_phone", "customer_name",
    "pocfirstname", "poclastname", "pocfullname", "pocphone", "pocemail",
    "pocaddress", "poc_first_name", "poc_last_name", "poc_full_name",
    "poc_phone", "poc_email", "requestcontact",
    "first_name", "last_name", "firstname", "lastname",
    "primaryfirstname", "primarylastname",
    "email_address", "phone_number", "phone_numb", "phoneno", "phone_no",
    "daytime_phone",
    "cellphone", "workphone", "homephone",
    "cell_phone", "work_phone", "home_phone",
    "contact_name", "contact_email", "contact_phone",
    "contact_first_name", "contact_last_name", "contact_fax", "account_name",
    "submitter_name", "submitter_email", "submitter_phone",
    "authorname", "authorna_1", "authoremai", "authortele",
    "author_name", "author_email", "author_telephone",
})

# Contact tokens always dropped at Parquet ingestion and stripped from
# top_values, but quarantined only when populated or tagged pii_restricted.
PII_DROP_TOKENS = PII_FIELD_TOKENS | frozenset({
    "email", "phone", "phonenumber", "primary_person",
    "reporter_display", "reporter_id", "contact_info", "contact_name_first",
    "contact_name_last", "customer_zip", "customer_zip_code",
}) | private_rules.CONTACT_COLUMNS


def is_pii_column(col_name: str) -> bool:
    """True when a raw column name matches a direct-contact PII token."""
    tok = re.sub(r"[^a-z0-9]+", "_", (col_name or "").lower()).strip("_")
    return tok in PII_DROP_TOKENS


def contact_columns(columns) -> set:
    """
    Columns that hold a resident's contact details. A bare "name" is a
    person's name when it sits beside a phone or email column.
    """
    found = {c for c in columns if is_pii_column(c)}
    if found:
        found |= {c for c in columns if c.strip().lower() == "name"}
    return found


def columns_to_request(columns: list) -> list:
    """The columns to ask a portal for, or [] when none has to be left out."""
    hidden = contact_columns(columns)
    return [c for c in columns if c not in hidden] if hidden else []


def open_parquet(path):
    """Open a file to read it in batches, without loading all of it first."""
    return pq.ParquetFile(str(path), pre_buffer=False)


class ParquetStreamWriter:
    """PII-minimizing string-safe streaming Zstandard Parquet writer."""

    def __init__(self, path: Path, columns: list):
        self.path = Path(path)
        self.columns = list(dict.fromkeys(columns))
        self.writer = None
        self.rows_written = 0

    def write_rows(self, rows: list) -> None:
        if not rows or pa is None or pq is None:
            return
        if self.writer is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            # Capture extra synthetic columns (e.g. _geom_lat/_geom_lon) while
            # excluding known direct resident contact PII columns at ingestion.
            names = dict.fromkeys([*self.columns, *rows[0]])
            hidden = contact_columns(names)
            self.columns = [c for c in names if c not in hidden]
            schema = pa.schema([(c, pa.string()) for c in self.columns])
            self.writer = pq.ParquetWriter(
                str(self.path), schema, compression="zstd"
            )
        cols_data = {
            c: [
                None if r.get(c) is None else str(r.get(c))
                for r in rows
            ]
            for c in self.columns
        }
        table = pa.Table.from_pydict(cols_data, schema=self.writer.schema)
        self.writer.write_table(table)
        self.rows_written += len(rows)
        logger.debug("%d rows so far", self.rows_written)

    def close(self) -> int:
        if self.writer is not None:
            self.writer.close()
            self.writer = None
        if self.path.exists():
            return self.path.stat().st_size
        return 0
