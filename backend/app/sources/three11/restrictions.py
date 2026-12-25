"""Which 311 feeds the portal may not offer for download, and why."""

import re

from . import metrics, private_rules

PII_FIELD_TOKENS = metrics.PII_FIELD_TOKENS
PII_DROP_TOKENS = metrics.PII_DROP_TOKENS

# Official Tier-(i) places whose upstream API metadata or published Open Data
# Terms of Use carry an explicit open-redistribution license (Public Domain,
# CC0, ODC-PDDL, CC BY, or unrestricted municipal open license; audited Dec. 2026
# in paper/311/verification/source_license_matrix.csv).
VERIFIED_OPEN_LICENSE_GEOIDS = frozenset({
    "0107000", "0446000", "0455000", "0473000", "0622678", "0644000",
    "0653000", "0666000", "0667000", "0668000", "0807850", "0937000",
    "1150000", "1225175", "1342425", "1703012", "1751622", "1805860",
    "2148006", "2205000", "2255000", "2404000", "2507000", "2511000",
    "2582000", "2743000", "2938000", "3436000", "3611000", "3712000",
    "3915000", "4159000", "4261000", "4805000", "4819000", "4835000",
    "4841464", "5157000", "5303180", "5363000", "5553000",
})


def is_pii_restricted(src: dict, attributes=None) -> bool:
    """True when upstream feed exposes unredacted direct-contact PII fields."""
    if "pii_restricted" in (src.get("parse_notes") or "").lower():
        return True
    for attr in attributes or ():
        raw = attr.get("raw_name") if isinstance(attr, dict) else str(attr)
        tok = re.sub(r"[^a-z0-9]+", "_", (raw or "").lower()).strip("_")
        if tok in PII_FIELD_TOKENS:
            return True
    return False


def is_unsafe_pii_url(url: str) -> bool:
    low = (url or "").lower()
    return any(t in low for t in ("arcgis.com", "featureserver", "mapserver"))


def is_redistribution_restricted(src: dict, attributes=None) -> bool:
    """Block raw redistribution for vendor/viewer, vendor-copyright, ToU, or PII feeds."""
    sid = (src.get("source_id") or "").strip()
    am = (src.get("access_method") or "").lower()
    url = f"{src.get('api_url') or ''} {src.get('dataset_url') or ''}".lower()
    name = (src.get("dataset_name") or "").lower()
    notes = (src.get("parse_notes") or "").lower()
    blocked_checks = (
        sid in private_rules.BLOCKED_SOURCE_IDS,
        am in ("viewer_json", "json", "seeclickfix"),
        "fz3kpskgk9inmjh8" in url,
        "seeclickfix" in name,
        "vendor_copyright" in notes,
    )
    return any(blocked_checks) or is_pii_restricted(src, attributes)
