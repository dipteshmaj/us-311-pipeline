"""
Nationwide 311 & resident service-request portal discovery across ALL 32,330
US Census Places and 3,222 US Counties (no population cutoff): Gazetteer +
spatial county assignment + CISA .gov / Wikidata official websites + polite
async homepage/1-hop 311 portal crawl persisted to `us_311.db`.
"""

import argparse
import asyncio
import csv
import html as html_lib
import io
import json
import re
import sqlite3
import sys
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

import httpx
from shapely.geometry import Point, shape
from shapely.strtree import STRtree

from . import db

USER_AGENT = "KriponUSPortal/1.0 (+https://kripon.com/us)"
GAZETTEER_URL = (
    "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/"
    "2024_Gazetteer/2024_Gaz_place_national.zip"
)
CISA_DOTGOV_URL = (
    "https://raw.githubusercontent.com/cisagov/dotgov-data/main/"
    "current-full.csv"
)
WIKIDATA_SPARQL_URL = "https://query.wikidata.org/sparql"

_BAD_WEBSITE_HOST_RE = re.compile(
    r"(wikipedia\.org|wikidata\.org|facebook\.com|fb\.com|twitter\.com|"
    r"x\.com|instagram\.com|youtube\.com|linkedin\.com|tiktok\.com|"
    r"nextdoor\.com|archive\.org|city-data\.com|census\.gov|yelp\.com|"
    r"tripadvisor\.com|chamberofcommerce\.com)",
    re.I,
)
_SUBAGENCY_ORG_RE = re.compile(
    r"\b(police|sheriff|fire|ems|court|courts|library|housing|transit|"
    r"water|sewer|utility|utilities|parks?|recreation|school|airport|port|"
    r"economic|development|tourism|convention|visitors|clerk|assessor|"
    r"treasurer|prosecutor|attorney|health|hospital|museum|zoo|cemetery|"
    r"parking|authority|commission|board|district|agency|department|dept|"
    r"pd|fd|rescue|ambulance|sanitation|planning|zoning|retirement|pension)\b",
    re.I,
)
_SUBAGENCY_DOMAIN_RE = re.compile(
    r"(pd|fd|police|sheriff|fire|ems|court|courts|lib|library|water|sewer|"
    r"transit|housing|parks|airport|tour|visit|econ|jobs|elections?|"
    r"clerk|assessor|health|schools?)\.gov$",
    re.I,
)

# Link & iframe extraction
_ANCHOR_RE = re.compile(
    r"<a\b[^>]*\bhref\s*=\s*(?:\"([^\"]+)\"|'([^']+)'|([^\s>]+))[^>]*>(.*?)</a>",
    re.I | re.S,
)
_IFRAME_RE = re.compile(
    r"<iframe\b[^>]*\bsrc\s*=\s*(?:\"([^\"]+)\"|'([^']+)'|([^\s>]+))",
    re.I | re.S,
)
_SCRIPT_STYLE_RE = re.compile(
    r"<(script|style|noscript)\b[^>]*>.*?</\1>", re.I | re.S
)
_TAG_RE = re.compile(r"<[^>]+>")
_SKIP_EXT_RE = re.compile(
    r"\.(pdf|docx?|xlsx?|pptx?|zip|csv|xml|json|jpe?g|png|gif|svg|webp|"
    r"mp[34]|mov|avi|ics|rss)(\?|$)",
    re.I,
)

# Civic 311 / Service Request vendors: (vendor_name, regex_on_url, needs_311_ctx)
_VENDOR_PATTERNS = (
    ("SeeClickFix", re.compile(r"seeclickfix\.com|/seeclickfix\b", re.I), False),
    ("CivicPlus RequestTracker",
     re.compile(r"/requesttracker\.aspx|/requesttracker\b", re.I), False),
    ("QAlert", re.compile(r"qscend\.com|qalert", re.I), False),
    ("PublicStuff", re.compile(r"publicstuff\.com", re.I), False),
    ("GOGov", re.compile(r"gogovapps\.com|/gogov\b", re.I), False),
    ("MyCivic", re.compile(r"mycivicapps\.com", re.I), False),
    ("Comcate", re.compile(r"comcate\.com", re.I), False),
    ("RockSolid", re.compile(r"(oneview|rocksolid)\.com", re.I), True),
    ("GovQA", re.compile(r"(govqa\.us|mycusthelp\.com)", re.I), True),
    ("Accela", re.compile(r"accela\.com", re.I), True),
    ("OpenGov", re.compile(r"opengov\.com", re.I), True),
    ("Cityworks", re.compile(r"cityworks", re.I), True),
    ("Cartegraph", re.compile(r"cartegraph", re.I), True),
    ("iWorQ", re.compile(r"iworq\.net", re.I), True),
    ("CitizenServe", re.compile(r"citizenserve\.com", re.I), True),
    ("Tyler 311", re.compile(r"tyler(311|tech|portico)", re.I), True),
    ("ServiceNow", re.compile(r"service-now\.com", re.I), True),
    ("Salesforce 311", re.compile(r"(force\.com|salesforce\.com)", re.I), True),
)

_SUBDOMAIN_311_RE = re.compile(
    r"^https?://(www\.)?(my|ask|city|go)?311\.[a-z0-9.-]+", re.I
)
_STRONG_PORTAL_TEXT_RE = re.compile(
    r"(\b311\b|\b3-1-1\b|\bsee\s*click\s*fix\b|\brequest\s*tracker\b|"
    r"\breport\s+(?:a|an)\s+(?:concern|problem|issue|pothole|streetlight|"
    r"street\s*light|outage|graffiti|violation|code\s*violation|dumping|"
    r"maintenance|hazard)\b|\breport\s+(?:concern|issue|problem|it)\b|"
    r"\b(?:citizen|resident|customer|public\s*works|city|town|village|"
    r"county)?\s*service\s*requests?\b|\bsubmit\s+(?:a\s+)?(?:service\s*)?"
    r"(?:request|concern|issue|complaint|ticket)\b|\brequest\s+(?:a\s+)?"
    r"service\b|\bcitizen\s*(?:action|request|support)\s*center\b|"
    r"\baction\s*center\b|\bfix\s*it\b|\bfixit\b|"
    r"\bnon-?emergency\s*(?:service|request|report)\b)",
    re.I,
)
_STRONG_PORTAL_URL_RE = re.compile(
    r"(/311(/|$|\?)|/my311\b|/ask311\b|seeclickfix|requesttracker|"
    r"report[-_]?a[-_]?(concern|problem|issue|pothole|streetlight)|"
    r"report[-_]?(concern|issue|problem|it)\b|service[-_]?requests?|"
    r"citizen[-_]?requests?|resident[-_]?requests?|submit[-_]?a[-_]?request|"
    r"action[-_]?center|fix[-_]?it|qalert|crm[-_]?request)",
    re.I,
)
_FALSE_POSITIVE_RE = re.compile(
    r"(\bfoia\b|\bfreedom\s+of\s+information\b|\bpublic\s+records?\b|"
    r"\bopen\s+records?\b|\brecords?\s+requests?\b|\bright\s+to\s+know\b|"
    r"\bsunshine\s+law\b|\bpra\s+request\b|\bpolice\s+report\b|"
    r"\bcrash\s+report\b|\baccident\s+report\b|\bcrime\s+(?:tip|report)\b|"
    r"\bfire\s+report\b|\bannual\s+report\b|\bfinancial\s+report\b|"
    r"\bwater\s+quality\s+report\b|\bconsumer\s+confidence\b|"
    r"\bbudget\s+report\b|\baudit\s+report\b|\bcomprehensive\s+annual\b|"
    r"\bbuilding\s+permit\b|\bapply\s+for\s+(?:a\s+)?permit\b|"
    r"\bpay\s+(?:a\s+|my\s+|your\s+)?bill\b|\butility\s+bill\b|"
    r"\bwater\s+bill\b|\btax\s+bill\b|\bjob\s+openings?\b|\bcareers?\b|"
    r"\bemployment\b|\bagenda\b|\bminutes\b|\bcalendar\b|\bbids?\b|\brfp\b|"
    r"\btranscript\b|\bbirth\s+cert|\bdeath\s+cert|\bmarriage\s+lic|"
    r"\bvital\s+records?\b|\bcourt\s+records?\b|\bbackground\s+check\b|"
    r"\bzoning\s+request\b|\bspecial\s+event\b|\bblock\s+party\b|"
    r"\bfacility\s+rental\b|\bpark\s+reserv|\bshelter\s+reserv|"
    r"\blibrary\s+card\b|\babsentee\b|\bvoter\b|\bemployee\s+self\b|"
    r"\bstaff\s+login\b|\bwebmail\b|\bsign\s+in\b)",
    re.I,
)
_EXPLICIT_311_OVERRIDE_RE = re.compile(
    r"(\b311\b|\b3-1-1\b|seeclickfix|requesttracker|service\s*requests?|"
    r"report\s+(?:a|an)\s+(?:concern|problem|issue|pothole|streetlight)|"
    r"citizen\s*requests?|fix\s*it)",
    re.I,
)
_VOICE_311_RE = re.compile(
    r"(\b(?:dial|call|calling|phone|text)\s+(?:3-1-1|311)\b|"
    r"\b3-1-1\s+(?:call\s+center|customer\s+service|hotline|phone|line|"
    r"service\s+center|contact\s+center|non-?emergency)\b|"
    r"\b311\s+(?:call\s+center|customer\s+service|hotline|contact\s+center|"
    r"help\s*line|information\s+line|non-?emergency)\b)",
    re.I,
)
_OPEN_DATA_URL_RE = re.compile(
    r"(hub\.arcgis\.com|opendata\.arcgis\.com|socrata\.com|"
    r"^https?://data\.[a-z0-9-]+\.(gov|org|us|com)(/|$)|"
    r"/open[-_]?data(/|$|\?))",
    re.I,
)
_OPEN_DATA_TEXT_RE = re.compile(
    r"\bopen\s+data(?:\s+portal)?\b|\bdata\s+portal\b", re.I
)
_OPEN_RECORDS_RE = re.compile(r"\bopen\s+records?\b|\bfoia\b", re.I)


def normalize_place_name(name: str) -> str:
    """Normalize municipal/county name for exact matching across registries."""
    s = (name or "").lower().strip()
    s = re.sub(r"\s*\(balance\)\s*$", "", s)
    s = re.sub(
        r"\s+(metropolitan|metro|unified|consolidated)\s+government$", "", s
    )
    s = re.sub(
        r"^(city\s+and\s+county|city\s+and\s+borough|charter\s+township|incorporated\s+village|"
        r"municipality|city|town|village|borough|township|county|parish)\s+of\s+", "", s,
    )
    s = re.sub(
        r"\s+(city\s+and\s+borough|census\s+area|municipality|city|town|village|borough|"
        r"township|cdp|county|parish|zona\s+urbana|comunidad)$", "", s,
    )
    s = re.sub(r"\bsaint\b", "st", s)
    s = re.sub(r"\bmount\b", "mt", s)
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def _clean_text(raw: str) -> str:
    return re.sub(r"\s+", " ", html_lib.unescape(_TAG_RE.sub(" ", raw or ""))).strip()


def _detect_vendor(url: str, combined_text: str):
    """Return (vendor_name, score) if URL matches a known 311/CRM vendor."""
    for vendor, pat, needs_ctx in _VENDOR_PATTERNS:
        if pat.search(url):
            if needs_ctx and not _EXPLICIT_311_OVERRIDE_RE.search(combined_text):
                continue
            if _FALSE_POSITIVE_RE.search(combined_text) and not _EXPLICIT_311_OVERRIDE_RE.search(combined_text):
                continue
            return vendor, (105 if not needs_ctx else 92)
    return None, 0


def _safe_urljoin(base_url: str, href: str):
    try:
        return urllib.parse.urljoin(base_url, href).split("#", 1)[0]
    except ValueError:
        return None


_CIVICPLUS_311_PATH_RE = re.compile(r"/311/([^/?#]+)", re.I)
_CIVICPLUS_311_GOOD_SLUG_RE = re.compile(
    r"(311|request|report|service|concern|issue|portal|submit|fix|action|help|"
    r"citizen|resident|customer|contact|call|complaint|crm|seeclickfix|public[-_]?works|city[-_]?hall)", re.I,
)


def is_civicplus_311_collision(url: str) -> bool:
    """Detect CivicPlus numeric page-ID /311/<unrelated-slug> collisions."""
    m = _CIVICPLUS_311_PATH_RE.search(url or "")
    return bool(m and not _CIVICPLUS_311_GOOD_SLUG_RE.search(m.group(1)))


def _score_candidate(abs_url: str, anchor_text: str, base_host: str):
    """Score one hyperlink/iframe as a 311/service-request portal candidate."""
    low_url = abs_url.lower()
    try:
        parsed = urllib.parse.urlparse(abs_url)
    except ValueError:
        return None
    host = (parsed.netloc or "").lower()
    if (
        not low_url.startswith(("http://", "https://")) or not host
        or _SKIP_EXT_RE.search(low_url) or _BAD_WEBSITE_HOST_RE.search(low_url)
        or is_civicplus_311_collision(abs_url)
    ):
        return None

    clean_anchor = anchor_text[:120].strip()
    combined = f"{parsed.path} {parsed.query} {clean_anchor}"
    vendor, vscore = _detect_vendor(abs_url, combined)
    if vendor:
        is_foia_govqa = (
            vendor == "GovQA" and _FALSE_POSITIVE_RE.search(clean_anchor)
            and "service request" not in clean_anchor.lower()
            and "311" not in combined.lower()
        )
        return None if is_foia_govqa else {
            "url": abs_url, "name": clean_anchor or vendor, "vendor": vendor,
            "score": vscore, "is_direct_vendor": True,
            "same_host": host == base_host,
        }

    if _SUBDOMAIN_311_RE.match(abs_url):
        return {
            "url": abs_url, "name": clean_anchor or "311 Service Portal",
            "vendor": "Municipal 311", "score": 100, "is_direct_vendor": True,
            "same_host": host == base_host,
        }

    has_false_pos = bool(_FALSE_POSITIVE_RE.search(combined))
    has_strong_text = bool(_STRONG_PORTAL_TEXT_RE.search(clean_anchor))
    has_strong_url = bool(_STRONG_PORTAL_URL_RE.search(abs_url))
    score = (45 if has_strong_url else 0) + (40 if has_strong_text else 0)
    if re.search(r"see\s*click\s*fix|request\s*tracker|\b311\b|\b3-1-1\b",
                 combined, re.I):
        score += 15
    if re.search(r"report\s+(?:a|an)\s+(?:concern|problem|issue|pothole)",
                 combined, re.I):
        score += 10
    if has_false_pos:
        score -= 20

    invalid = (
        not (has_strong_text or has_strong_url)
        or (has_false_pos and not _EXPLICIT_311_OVERRIDE_RE.search(clean_anchor))
        or score < 40
    )
    return None if invalid else {
        "url": abs_url, "name": clean_anchor or "Resident Service Requests",
        "vendor": "SeeClickFix" if "seeclickfix" in combined.lower() else None,
        "score": score, "is_direct_vendor": False,
        "same_host": host == base_host,
    }


def extract_portal_signals(html_text: str, base_url: str) -> dict:
    """
    Parse one HTML page and return:
      - best_portal: dict or None ({url, name, vendor, score, is_direct_vendor, same_host})
      - open_data_url: str or None
      - voice_311: 'yes' or None
    """
    if not html_text:
        return {"best_portal": None, "open_data_url": None, "voice_311": None}

    try:
        base_host = (urllib.parse.urlparse(base_url).netloc or "").lower()
    except ValueError:
        base_host = ""
    candidates = []
    open_data_url = None
    seen_urls = set()

    for m in _ANCHOR_RE.finditer(html_text):
        raw_href = html_lib.unescape(
            (m.group(1) or m.group(2) or m.group(3) or "").strip()
        )
        if not raw_href or raw_href.startswith(("#", "mailto:", "tel:", "javascript:")):
            continue
        abs_url = _safe_urljoin(base_url, raw_href)
        if not abs_url:
            continue
        anchor_text = _clean_text(m.group(4))

        if open_data_url is None and not _OPEN_RECORDS_RE.search(anchor_text):
            if _OPEN_DATA_URL_RE.search(abs_url) or _OPEN_DATA_TEXT_RE.search(
                anchor_text
            ):
                if (abs_url.startswith(("http://", "https://"))
                        and not _SKIP_EXT_RE.search(abs_url)
                        and not _BAD_WEBSITE_HOST_RE.search(abs_url)):
                    open_data_url = abs_url

        cand = _score_candidate(abs_url, anchor_text, base_host)
        if cand and cand["url"] not in seen_urls:
            seen_urls.add(cand["url"])
            candidates.append(cand)

    for m in _IFRAME_RE.finditer(html_text):
        raw_src = html_lib.unescape(
            (m.group(1) or m.group(2) or m.group(3) or "").strip()
        )
        if not raw_src:
            continue
        abs_url = _safe_urljoin(base_url, raw_src)
        if not abs_url:
            continue
        vendor, vscore = _detect_vendor(abs_url, abs_url)
        if vendor and abs_url not in seen_urls:
            seen_urls.add(abs_url)
            candidates.append({
                "url": abs_url,
                "name": f"{vendor} Service Request Portal",
                "vendor": vendor,
                "score": vscore + 5,
                "is_direct_vendor": True,
                "same_host": False,
            })

    best_portal = None
    if candidates:
        candidates.sort(
            key=lambda c: (c["score"], c["is_direct_vendor"], -len(c["url"])),
            reverse=True,
        )
        best_portal = candidates[0]

    visible = _clean_text(_SCRIPT_STYLE_RE.sub(" ", html_text))
    voice_311 = "yes" if _VOICE_311_RE.search(visible) else None

    return {
        "best_portal": best_portal,
        "open_data_url": open_data_url,
        "voice_311": voice_311,
    }


def _fetch_url_bytes(url: str, timeout: int = 60) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def _sparql_query(query: str, timeout: int = 90) -> list:
    url = f"{WIKIDATA_SPARQL_URL}?format=json&query={urllib.parse.quote(query)}"
    data = json.loads(_fetch_url_bytes(url, timeout=timeout).decode("utf-8"))
    return data["results"]["bindings"]


def load_gazetteer() -> tuple:
    """Return (inc_geoids, gnis_to_geoid, lsad_by_geoid) from 2024 Gazetteer."""
    zbytes = _fetch_url_bytes(GAZETTEER_URL, timeout=60)
    inc_gids = set()
    gnis_to_gid = {}
    lsad_map = {}
    with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
        with zf.open(zf.namelist()[0]) as fh:
            for line in fh:
                parts = line.decode("utf-8", "ignore").rstrip("\r\n").split("\t")
                if len(parts) < 4 or parts[0] == "USPS":
                    continue
                gid = parts[1].strip()
                gnis = parts[2].strip().lstrip("0")
                lsad_name = parts[3].strip()
                lsad_map[gid] = lsad_name
                if gnis:
                    gnis_to_gid[gnis] = gid
                low = lsad_name.lower()
                if not (
                    low.endswith(" cdp")
                    or low.endswith(" zona urbana")
                    or low.endswith(" comunidad")
                ):
                    inc_gids.add(gid)
    return inc_gids, gnis_to_gid, lsad_map


def assign_places_to_counties(us_data_conn: sqlite3.Connection,
                              places: dict) -> dict:
    """Spatially match every Census Place centroid to its containing county."""
    by_state_geoms = {}
    by_state_meta = {}
    for cfips, cname, st, gj in us_data_conn.execute(
        "SELECT geo_id, name, state, geojson FROM census_shapes_county_2024"
    ):
        if not gj:
            continue
        geom = shape(json.loads(gj))
        by_state_geoms.setdefault(st, []).append(geom)
        by_state_meta.setdefault(st, []).append((cfips, cname))

    trees = {st: STRtree(geoms) for st, geoms in by_state_geoms.items()}
    mapping = {}
    for gid, info in places.items():
        st = info["state"]
        lat, lon = info.get("lat"), info.get("lon")
        tree = trees.get(st)
        if tree is None or lat is None or lon is None:
            continue
        pt = Point(lon, lat)
        geoms = by_state_geoms[st]
        meta = by_state_meta[st]
        matched = None
        for idx in tree.query(pt):
            if geoms[idx].covers(pt):
                matched = meta[idx]
                break
        if matched is None:
            nearest_idx = tree.nearest(pt)
            matched = meta[int(nearest_idx)]
        mapping[gid] = matched
    return mapping


_WKT_POINT_RE = re.compile(
    r"Point\(\s*(-?\d+(?:\.\d+)?)\s+(-?\d+(?:\.\d+)?)\s*\)", re.I
)


def _wikidata_spatial_fallback(us_data_conn: sqlite3.Connection,
                               missing_inc: set) -> dict:
    """Match Wikidata US municipalities (P625 -> P856) into place polygons."""
    if not missing_inc:
        return {}
    geoms, gids = [], []
    for gid, gj in us_data_conn.execute(
        "SELECT geo_id, geojson FROM census_shapes_place_2024"
    ):
        if gid in missing_inc and gj:
            geoms.append(shape(json.loads(gj)))
            gids.append(gid)
    if not geoms:
        return {}
    tree = STRtree(geoms)
    q = (
        "SELECT ?coord ?w WHERE { "
        "VALUES ?cls { wd:Q1093829 wd:Q15127012 wd:Q751708 wd:Q408804 } "
        "?item wdt:P31 ?cls . ?item wdt:P856 ?w . ?item wdt:P625 ?coord . }"
    )
    matched = {}
    for b in _sparql_query(q):
        w = b["w"]["value"].strip()
        if not w.startswith("http") or _BAD_WEBSITE_HOST_RE.search(w):
            continue
        m = _WKT_POINT_RE.match(b["coord"]["value"].strip())
        if not m:
            continue
        pt = Point(float(m.group(1)), float(m.group(2)))
        for idx in tree.query(pt):
            if geoms[idx].covers(pt):
                gid = gids[idx]
                if gid not in matched or ".gov" in w.lower():
                    matched[gid] = w
                break
    return matched


def resolve_official_websites(us_data_conn: sqlite3.Connection, places: dict,
                              counties: dict, inc_gids: set,
                              gnis_to_gid: dict) -> tuple:
    """Combine CISA .gov + Wikidata P774/P590/P625/P882 official websites."""
    by_name_st, by_prefix_st = {}, {}
    for gid, p in places.items():
        st, is_inc = p["state"], gid in inc_gids
        norm = normalize_place_name(p["name"])
        targets = [(by_name_st, (norm, st))]
        if "-" in p["name"] or "/" in p["name"]:
            targets.append((by_prefix_st, (norm.split(" ", 1)[0], st)))
        for tmap, key in targets:
            if not key[0]:
                continue
            prev = tmap.get(key)
            if (
                prev is None
                or (is_inc and prev not in inc_gids)
                or (is_inc == (prev in inc_gids)
                    and p["pop"] > places[prev]["pop"])
            ):
                tmap[key] = gid

    county_by_ns = {
        (normalize_place_name(co["name"]), co["state"]): cfips
        for cfips, co in counties.items()
    }

    cisa_text = _fetch_url_bytes(CISA_DOTGOV_URL, timeout=60).decode(
        "utf-8", "ignore"
    )
    cisa_places, cisa_p_score = {}, {}
    cisa_counties, cisa_c_score = {}, {}
    for row in csv.DictReader(io.StringIO(cisa_text)):
        dtype = (row.get("Domain type") or "").strip()
        dom = (row.get("Domain name") or "").strip().lower()
        st = (row.get("State") or "").strip().upper()
        org = (row.get("Organization name") or "").strip()
        sub = (row.get("Suborganization name") or "").strip()
        city = (row.get("City") or "").strip()
        if not dom or not st or sub:
            continue
        if _SUBAGENCY_ORG_RE.search(org) or _SUBAGENCY_DOMAIN_RE.search(dom):
            continue
        if dtype == "City":
            gid = (
                by_name_st.get((normalize_place_name(org), st))
                or by_name_st.get((normalize_place_name(city), st))
                or by_prefix_st.get((normalize_place_name(org), st))
            )
            if not gid:
                continue
            score = (
                (10 if re.match(
                    r"^(city|town|village|borough|municipality)\s+of\s+",
                    org, re.I,
                ) else 0)
                + (5 if by_name_st.get((normalize_place_name(org), st)) == gid
                   else 0)
                - len(dom) / 100.0
            )
            if gid not in cisa_p_score or score > cisa_p_score[gid]:
                cisa_p_score[gid] = score
                cisa_places[gid] = f"https://{dom}"
        elif dtype == "County":
            cfips = county_by_ns.get((normalize_place_name(org), st))
            if not cfips:
                continue
            score = (5 if ("county" in org.lower() or "parish" in org.lower())
                     else 0) - len(dom) / 100.0
            if cfips not in cisa_c_score or score > cisa_c_score[cfips]:
                cisa_c_score[cfips] = score
                cisa_counties[cfips] = f"https://{dom}"

    def _keep(target, key, url):
        if url.startswith("http") and not _BAD_WEBSITE_HOST_RE.search(url):
            if key not in target or ".gov" in url.lower():
                target[key] = url

    wd_p774, wd_p590, wd_counties = {}, {}, {}
    for b in _sparql_query(
        "SELECT ?fips ?w WHERE { ?item wdt:P774 ?fips . ?item wdt:P856 ?w . }"
    ):
        gid = re.sub(r"\D+", "", b["fips"]["value"]).zfill(7)
        if gid in places:
            _keep(wd_p774, gid, b["w"]["value"].strip())
    for b in _sparql_query(
        "SELECT ?gnis ?w WHERE { ?item wdt:P590 ?gnis . ?item wdt:P856 ?w . }"
    ):
        gid = gnis_to_gid.get(b["gnis"]["value"].strip().lstrip("0"))
        if gid and gid in places:
            _keep(wd_p590, gid, b["w"]["value"].strip())
    for b in _sparql_query(
        "SELECT ?fips ?w WHERE { ?item wdt:P882 ?fips . ?item wdt:P856 ?w . }"
    ):
        cfips = re.sub(r"\D+", "", b["fips"]["value"]).zfill(5)
        if cfips in counties:
            _keep(wd_counties, cfips, b["w"]["value"].strip())

    place_sites = {}
    for gid in places:
        if gid in cisa_places:
            place_sites[gid] = (cisa_places[gid], "cisa_dotgov")
        elif gid in wd_p774:
            place_sites[gid] = (wd_p774[gid], "wikidata_p774")
        elif gid in wd_p590:
            place_sites[gid] = (wd_p590[gid], "wikidata_p590")

    missing_inc = (inc_gids & set(places)) - set(place_sites)
    for gid, url in _wikidata_spatial_fallback(
        us_data_conn, missing_inc
    ).items():
        place_sites[gid] = (url, "wikidata_p625")

    county_sites = {}
    for cfips in counties:
        if cfips in cisa_counties:
            county_sites[cfips] = (cisa_counties[cfips], "cisa_dotgov")
        elif cfips in wd_counties:
            county_sites[cfips] = (wd_counties[cfips], "wikidata_p882")

    return place_sites, county_sites


async def _fetch_html(client: httpx.AsyncClient, url: str,
                      max_bytes: int = 262144) -> tuple:
    """Fetch up to `max_bytes` of HTML; return (status_str, final_url, text)."""
    status, final_url, body = "error", url, ""
    try:
        async with client.stream("GET", url) as resp:
            ctype = (resp.headers.get("content-type") or "").lower()
            status = str(resp.status_code)
            final_url = str(resp.url)
            if resp.status_code < 400:
                if ctype and ("html" not in ctype and "xhtml" not in ctype
                              and "text/plain" not in ctype):
                    status = f"{status}_nonhtml"
                else:
                    chunks, read = [], 0
                    async for chunk in resp.aiter_bytes():
                        chunks.append(chunk)
                        read += len(chunk)
                        if read >= max_bytes:
                            break
                    body = b"".join(chunks).decode("utf-8", "ignore")
    except httpx.TimeoutException:
        status = "timeout"
    except httpx.TooManyRedirects:
        status = "redirects"
    except httpx.HTTPError:
        status = "http_error"
    except Exception:
        status = "error"
    return status, final_url, body


async def _crawl_one_site(client: httpx.AsyncClient, sem: asyncio.Semaphore,
                          url: str) -> dict:
    """Fetch homepage (+ optional 1-hop hub page) and extract 311 signals."""
    async with sem:
        status, final_url, body = await _fetch_html(client, url)
        # Fallback http -> https or https -> http on connection failure
        if not body and status in ("http_error", "error"):
            alt = (
                "http://" + url[8:] if url.startswith("https://")
                else "https://" + url[7:] if url.startswith("http://")
                else None
            )
            if alt:
                status, final_url, body = await _fetch_html(client, alt)

        if not body:
            return {
                "http_status": status, "final_url": final_url,
                "portal_url": None, "portal_name": None,
                "portal_vendor": None, "voice_311": None,
                "open_data_url": None,
            }

        sig = extract_portal_signals(body, final_url)
        best = sig["best_portal"]
        voice = sig["voice_311"]
        open_data = sig["open_data_url"]

        # Optional 1-hop refinement on internal municipal hub pages
        if best and best["same_host"] and not best["is_direct_vendor"]:
            if best["url"].rstrip("/") != final_url.rstrip("/"):
                c_status, c_final, c_body = await _fetch_html(
                    client, best["url"]
                )
                if c_status == "200" and c_body:
                    csig = extract_portal_signals(c_body, c_final)
                    if csig["voice_311"] and not voice:
                        voice = csig["voice_311"]
                    if csig["open_data_url"] and not open_data:
                        open_data = csig["open_data_url"]
                    cbest = csig["best_portal"]
                    if cbest and (
                        cbest["is_direct_vendor"]
                        or cbest["score"] > best["score"]
                    ):
                        best = cbest

        return {
            "http_status": status, "final_url": final_url,
            "portal_url": best["url"] if best else None,
            "portal_name": best["name"] if best else None,
            "portal_vendor": best["vendor"] if best else None,
            "voice_311": voice, "open_data_url": open_data,
        }


async def crawl_urls(url_items: list, concurrency: int = 120,
                     timeout: float = 8.0, label: str = "sites") -> dict:
    """
    Crawl [(item_id, url), ...] concurrently and return {item_id: result_dict}.
    """
    if not url_items:
        return {}
    sem = asyncio.Semaphore(concurrency)
    limits = httpx.Limits(max_connections=concurrency + 20, max_keepalive_connections=40)
    results, total, done, found_portals = {}, len(url_items), 0, 0

    async with httpx.AsyncClient(
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        },
        timeout=httpx.Timeout(timeout, connect=5.0),
        follow_redirects=True, max_redirects=5, verify=False, limits=limits,
    ) as client:
        async def _run(item_id, url):
            return item_id, await _crawl_one_site(client, sem, url)

        tasks = [asyncio.create_task(_run(iid, u)) for iid, u in url_items]
        for coro in asyncio.as_completed(tasks):
            iid, res = await coro
            results[iid] = res
            done += 1
            if res["portal_url"]:
                found_portals += 1
            if done % 1000 == 0 or done == total:
                print(
                    f"[{label}] {done:,}/{total:,} crawled "
                    f"({found_portals:,} dedicated 311/service portals found)",
                    flush=True,
                )
    return results


def _classify_tier(src_row, is_inc: int, portal_url, municipal_url,
                   county_311_sid, county_portal_url) -> str:
    tier = "no_portal_found"
    sc = src_row["dataset_scope"] if src_row is not None else ""
    if sc in ("comprehensive_active", "comprehensive_archived",
              "partial_subset"):
        tier = "row_level_dataset"
    elif sc == "dashboard_or_aggregate_only":
        tier = "dashboard_or_aggregate"
    elif portal_url:
        tier = "dedicated_311_portal"
    elif county_311_sid:
        tier = "county_311_covered"
    elif municipal_url:
        tier = "municipal_website_only"
    elif county_portal_url:
        tier = (
            "unincorporated_county_only" if not is_inc
            else "county_fallback_only"
        )
    return tier


def run_discovery(us_data_db: Path, us_311_db: Path, concurrency: int = 120,
                  resume: bool = True) -> dict:
    """Execute full nationwide portal discovery across all 32,330 US places."""
    data_conn = sqlite3.connect(str(us_data_db))
    data_conn.row_factory = sqlite3.Row
    db_conn = db.connect(us_311_db)

    # 1. Load all 32,330 ACS-2024 places and 3,222 counties
    acs_pops = {
        r["place_geoid"]: r["population"] or 0
        for r in data_conn.execute(
            "SELECT place_geoid, population FROM acs5_place_2024"
        )
    }
    places = {
        r["geo_id"]: {
            "geoid": r["geo_id"], "name": r["name"], "state": r["state"],
            "lat": r["latitude"], "lon": r["longitude"],
            "pop": acs_pops[r["geo_id"]],
        }
        for r in data_conn.execute(
            "SELECT geo_id, name, state, latitude, longitude "
            "FROM census_shapes_place_2024"
        )
        if r["geo_id"] in acs_pops
    }
    counties = {
        r["geo_id"]: {"fips": r["geo_id"], "name": r["name"], "state": r["state"]}
        for r in data_conn.execute("SELECT geo_id, name, state FROM census_shapes_county_2024")
    }
    print(f"Loaded {len(places):,} ACS-2024 places and {len(counties):,} counties.", flush=True)

    inc_gids, gnis_to_gid, lsad_map = load_gazetteer()
    place_to_county = assign_places_to_counties(data_conn, places)
    print(
        f"Spatial match complete: {len(place_to_county):,} places assigned "
        f"to counties; {len(inc_gids & set(places)):,} incorporated.",
        flush=True,
    )

    # Existing curated sources_311
    src_by_place, src_by_county = {}, {}
    for r in db_conn.execute("SELECT * FROM sources_311"):
        row = dict(r)
        pg, cf = row.get("place_geoid"), row.get("county_fips")
        if pg and len(pg) == 7:
            prev = src_by_place.get(pg)
            non_row = ("portal_no_open_data", "dashboard_or_aggregate_only")
            if prev is None or (prev["dataset_scope"] in non_row
                                and row["dataset_scope"] not in non_row):
                src_by_place[pg] = row
        if cf and len(cf) == 5 and (row.get("jurisdiction_type") or "").lower() == "county":
            src_by_county[cf] = row

    # 2. Resolve official websites (including spatial Wikidata fallback)
    place_sites, county_sites = resolve_official_websites(
        data_conn, places, counties, inc_gids, gnis_to_gid
    )
    data_conn.close()
    print(
        f"Resolved official websites: {len(place_sites):,} places, "
        f"{len(county_sites):,} counties.",
        flush=True,
    )

    # 3. Crawl county websites
    existing_counties = (
        {r["county_fips"]: dict(r)
         for r in db_conn.execute("SELECT * FROM county_portals_311")}
        if resume else {}
    )
    county_crawl = asyncio.run(crawl_urls(
        [(c, u) for c, (u, _) in county_sites.items()
         if c not in existing_counties],
        concurrency=concurrency, label="counties",
    ))

    county_records, county_rows_out, ts = {}, [], db.now_iso()
    for cfips, co in counties.items():
        c_src = src_by_county.get(cfips)
        if cfips in existing_counties and cfips not in county_crawl:
            rec = dict(existing_counties[cfips])
            if c_src and not rec.get("county_311_sid"):
                rec["county_311_sid"] = c_src["source_id"]
                if not rec.get("portal_url"):
                    rec["portal_url"] = c_src["portal_url"] or c_src["dataset_url"]
                    rec["portal_name"] = c_src["portal_name"] or c_src["dataset_name"]
                county_rows_out.append(rec)
            county_records[cfips] = rec
            continue
        site_url, site_src = county_sites.get(cfips, (None, None))
        crawled = county_crawl.get(cfips, {})
        rec = {
            "county_fips": cfips, "county_name": co["name"], "state": co["state"],
            "website_url": crawled.get("final_url") or site_url, "website_source": site_src,
            "portal_url": (c_src["portal_url"] or c_src["dataset_url"]) if c_src else crawled.get("portal_url"),
            "portal_name": (c_src["portal_name"] or c_src["dataset_name"]) if c_src else crawled.get("portal_name"),
            "portal_vendor": c_src["platform"] if c_src else crawled.get("portal_vendor"),
            "voice_311": c_src["voice_311"] if c_src else crawled.get("voice_311"),
            "open_data_url": c_src["dataset_url"] if c_src else crawled.get("open_data_url"),
            "county_311_sid": c_src["source_id"] if c_src else None,
            "http_status": crawled.get("http_status") or ("not_crawled" if not site_url else None),
            "checked_at": ts,
        }
        county_records[cfips] = rec
        county_rows_out.append(rec)

    if county_rows_out:
        db.upsert_county_portals(db_conn, county_rows_out)
        db_conn.commit()
    print(f"Saved {len(county_records):,} county portal rows.", flush=True)

    def _build_place_row(gid: str, crawled: dict, site_url, site_src) -> dict:
        p = places[gid]
        is_inc = 1 if gid in inc_gids else 0
        src_row = src_by_place.get(gid)
        cfips, cname = place_to_county.get(gid, (None, None))
        crec = county_records.get(cfips) if cfips else None
        municipal_url = crawled.get("final_url") or site_url
        curated_portal = src_row.get("portal_url") if src_row else None
        portal_url = curated_portal or crawled.get("portal_url")
        portal_name = (
            src_row.get("portal_name") if curated_portal
            else crawled.get("portal_name")
        )
        county_311_sid = crec.get("county_311_sid") if crec else None
        county_portal_url = (
            (crec.get("portal_url") or crec.get("website_url"))
            if crec else None
        )
        county_portal_name = (
            (crec.get("portal_name") or crec.get("county_name"))
            if crec else None
        )
        county_flag = county_311_sid or (
            "county_portal" if (crec and crec.get("portal_url")) else None
        )
        tier = _classify_tier(
            src_row, is_inc, portal_url, municipal_url,
            county_flag, county_portal_url,
        )
        return {
            "place_geoid": gid, "name": p["name"], "state": p["state"],
            "population": p["pop"], "is_incorporated": is_inc,
            "lsad_name": lsad_map.get(gid), "county_fips": cfips,
            "county_name": cname, "municipal_url": municipal_url,
            "municipal_url_source": site_src, "portal_url": portal_url,
            "portal_name": portal_name,
            "portal_vendor": crawled.get("portal_vendor"), "portal_tier": tier,
            "voice_311": ((src_row.get("voice_311") if src_row else None)
                          or crawled.get("voice_311")),
            "voice_311_url": src_row.get("voice_311_url") if src_row else None,
            "open_data_url": crawled.get("open_data_url"),
            "county_311_source_id": county_311_sid,
            "county_portal_url": county_portal_url,
            "county_portal_name": county_portal_name,
            "http_status": crawled.get("http_status") or (
                "not_crawled" if not site_url else None
            ),
            "checked_at": ts,
        }

    # 4. Crawl ALL municipal websites in checkpointed chunks of 2,500
    existing_places = {}
    if resume:
        for r in db_conn.execute("SELECT * FROM place_portals_311"):
            if r["http_status"] and r["http_status"] != "not_crawled":
                existing_places[r["place_geoid"]] = dict(r)

    place_to_crawl = [
        (g, u) for g, (u, _) in place_sites.items()
        if g not in existing_places
    ]
    place_crawl = {}
    for start in range(0, len(place_to_crawl), 2500):
        chunk = place_to_crawl[start:start + 2500]
        lbl = f"places {start + 1}-{start + len(chunk)}/{len(place_to_crawl)}"
        chunk_res = asyncio.run(
            crawl_urls(chunk, concurrency=concurrency, label=lbl)
        )
        place_crawl.update(chunk_res)
        db.upsert_place_portals(db_conn, [
            _build_place_row(g, chunk_res[g], *place_sites[g])
            for g in chunk_res
        ])
        db_conn.commit()

    # 5. Build and persist ALL 32,330 place_portals_311 rows
    place_rows_out, tier_counts = [], {}
    for gid in places:
        if gid in existing_places and gid not in place_crawl:
            prev = existing_places[gid]
            crawled = {
                "http_status": prev["http_status"], "final_url": prev["municipal_url"],
                "portal_url": prev["portal_url"], "portal_name": prev["portal_name"],
                "portal_vendor": prev["portal_vendor"], "voice_311": prev["voice_311"],
                "open_data_url": prev["open_data_url"],
            }
            site_url, site_src = prev["municipal_url"], prev["municipal_url_source"]
        else:
            site_url, site_src = place_sites.get(gid, (None, None))
            crawled = place_crawl.get(gid, {})
        row = _build_place_row(gid, crawled, site_url, site_src)
        tier_counts[row["portal_tier"]] = tier_counts.get(row["portal_tier"], 0) + 1
        place_rows_out.append(row)

    db.upsert_place_portals(db_conn, place_rows_out)
    db_conn.commit()
    db_conn.close()
    print("Nationwide 32,330-place portal tiers:", tier_counts, flush=True)
    return {"total_places": len(place_rows_out), "tiers": tier_counts}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Discover 311 portals across all US places.")
    parser.add_argument("--us-data-db", type=Path, default=db.DB_311_PATH.parent / "us_data.db")
    parser.add_argument("--us-311-db", type=Path, default=db.DB_311_PATH)
    parser.add_argument("--concurrency", type=int, default=120)
    parser.add_argument("--no-resume", action="store_true")
    args = parser.parse_args(argv)
    run_discovery(args.us_data_db, args.us_311_db, concurrency=args.concurrency, resume=not args.no_resume)
    return 0


if __name__ == "__main__":
    sys.exit(main())
