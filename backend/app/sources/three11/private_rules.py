"""
Rules that would identify withheld 311 feeds, read from a private JSON file.

The public code release leaves `private_rules.json` out: naming the feeds it
blocks, or the contact columns only one of them has, would reveal by
elimination which feeds are withheld to protect residents.
"""

import json
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

PATH = Path(__file__).resolve().parent / "private_rules.json"


def _load(path: Path) -> dict:
    if not path.exists():
        if __package__ != "us311":  # the installed command never has this file
            logger.warning(
                "%s is missing: license, terms-of-use and single-feed contact "
                "rules are off", path.name,
            )
        return {}
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


_RULES = _load(PATH)

# Feeds blocked by the publisher's license or terms of use.
BLOCKED_SOURCE_IDS = frozenset(_RULES.get("blocked_source_ids", ()))

# Contact columns that appear in one feed only.
CONTACT_COLUMNS = frozenset(_RULES.get("contact_columns", ()))
