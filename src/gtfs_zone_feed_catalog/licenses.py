"""What each catalog states about a feed's license, in one shape.

Read from the fields a row already carries as given, and only what is stated:
an SPDX id or a tag never turns into a flag. A flag nobody gives is absent,
which is not the same as `unknown` (the catalog says it does not know) and
neither is ever `yes`.
"""

from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterable

    from gtfs_zone_feed_catalog.catalog import Source

# The DMFR license flags. `no` is the restrictive answer to every one.
FLAGS = (
    "redistribution_allowed",
    "create_derived_product",
    "commercial_use_allowed",
    "use_without_attribution",
    "share_alike_optional",
)
FLAG_VALUES = ("yes", "no", "unknown")
UNSTATED = "unstated"

# The catalog's name for each text field -> ours.
ATLAS_KEYS = {
    "spdx_identifier": "spdx_id",
    "url": "url",
    "attribution_text": "attribution_text",
    "attribution_instructions": "attribution_instructions",
}
TRANSITOUS_KEYS = {
    "spdx-identifier": "spdx_id",
    "url": "url",
    # Not in Transitous' docs, but some region files spell it this way.
    "attribution_text": "attribution_text",
    "attribution-text": "attribution_text",
    "publisher": "publisher",
    "publisher-url": "publisher_url",
}

# A row's text fields a feed lists the distinct values of, and that list's key.
FEED_LISTS = {
    "spdx_id": "spdxIds",
    "attribution_text": "attributionTexts",
    "attribution_instructions": "attributionInstructions",
}


def camel(key: str) -> str:
    head, *rest = key.split("_")
    return head + "".join(part.title() for part in rest)


def _texts(stated: dict[str, Any], keys: dict[str, str]) -> dict[str, Any]:
    return {
        ours: value.strip()
        for theirs, ours in keys.items()
        if isinstance(value := stated.get(theirs), str) and value.strip()
    }


def _flag(value: object) -> str:
    """The flag's value; anything outside the DMFR enum is `unknown`."""
    text = value.strip().lower() if isinstance(value, str) else ""
    return text if text in FLAG_VALUES else "unknown"


def _mobility_database(source: Source) -> dict[str, Any]:
    info = source.fields.get("source_info") or {}
    id_key = "spdx_id" if info.get("license_is_spdx") else "id"
    license_ = _texts(info, {"license_id": id_key, "license_notes": "notes"})
    if source.license_url:
        license_["url"] = source.license_url
    if tags := info.get("license_tags"):
        license_["tags"] = list(tags)
    return license_


def row_license(source: Source) -> dict[str, Any]:
    """The row's license as its catalog states it; empty when it states none.
    The NTD has no license field."""
    if source.catalog == "mobilitydatabase":
        return _mobility_database(source)
    stated = source.fields.get("license")
    if not isinstance(stated, dict):
        return {}
    if source.catalog == "transitous":
        return _texts(stated, TRANSITOUS_KEYS)
    return _texts(stated, ATLAS_KEYS) | {
        flag: _flag(stated[flag]) for flag in FLAGS if stated.get(flag) is not None
    }


def merge_licenses(licenses: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Several rows' licenses as one: per flag `no` if any row says so, else
    `yes` if any does, else `unknown` if any does, else absent; and the
    distinct SPDX ids and attributions."""
    licenses = list(licenses)
    merged: dict[str, Any] = {}
    for flag in FLAGS:
        values = {license_[flag] for license_ in licenses if flag in license_}
        if values:
            merged[camel(flag)] = next(
                v for v in ("no", "yes", "unknown") if v in values
            )
    for key, plural in FEED_LISTS.items():
        if values := {license_[key] for license_ in licenses if key in license_}:
            merged[plural] = sorted(values)
    return merged


def license_fields(rows: Iterable[Source]) -> dict[str, Any]:
    """A feed's `license` (its schedule rows') and `realtimeLicense` (its
    realtime rows') in feeds.json: a `no` on one says nothing of the other."""
    rows = list(rows)
    merged = {
        key: merge_licenses(row_license(row) for row in rows if row.kind == kind)
        for key, kind in (("license", "static"), ("realtimeLicense", "rt"))
    }
    return {key: license_ for key, license_ in merged.items() if license_}


def license_stats(groups: Iterable[Iterable[Source]]) -> dict[str, Any]:
    """Over groups of rows (a catalog's entries, or feeds): how many state any
    license, how many have each SPDX id and attribution, and per flag how many
    have each value. A flag's counts add up to the number of groups."""
    stated = 0
    spdx_ids: Counter[str] = Counter()
    attributed: Counter[str] = Counter()
    flags: dict[str, Counter[str]] = {camel(flag): Counter() for flag in FLAGS}
    for group in groups:
        licenses = [license_ for row in group if (license_ := row_license(row))]
        merged = merge_licenses(licenses)
        stated += bool(licenses)
        spdx_ids.update(merged.get("spdxIds", ()))
        attributed.update(
            key
            for key in ("attributionTexts", "attributionInstructions")
            if key in merged
        )
        for flag, counts in flags.items():
            counts[merged.get(flag, UNSTATED)] += 1
    return {
        "stated": stated,
        "spdxIds": dict(spdx_ids),
        "attributionTexts": attributed["attributionTexts"],
        "attributionInstructions": attributed["attributionInstructions"],
    } | {flag: dict(counts) for flag, counts in flags.items()}
