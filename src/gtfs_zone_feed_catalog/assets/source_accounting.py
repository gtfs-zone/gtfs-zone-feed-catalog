"""Every entry each catalog lists, accounted for: read, kept, or excluded with
a reason. ``read == kept + sum(excluded)`` for every catalog. A kept entry
made at least one row of ``sources``; an entry whose rows ``drop_dangling``
removes counts as ``danglingReference`` instead."""

import logging
from dataclasses import dataclass, field

from dagster import asset

from gtfs_zone_feed_catalog.assets.sources import drop_dangling, merge
from gtfs_zone_feed_catalog.catalog import Listing

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class Accounting:
    read: int = 0
    kept: int = 0
    excluded: dict[str, int] = field(default_factory=dict)


def account(listings: dict[str, Listing]) -> dict[str, Accounting]:
    """Per catalog, its tally with the entries ``drop_dangling`` drops moved
    from kept to ``danglingReference``. Every URL-less row is one entry."""
    merged = merge(*(listing.rows for listing in listings.values()))
    kept_ids = {row.source_id for row in drop_dangling(merged)}
    result: dict[str, Accounting] = {}
    for catalog, listing in listings.items():
        tally = listing.tally
        dropped = sum(1 for row in listing.rows if row.source_id not in kept_ids)
        excluded = dict(tally.excluded)
        if dropped:
            excluded["danglingReference"] = dropped
        result[catalog] = Accounting(
            read=tally.read,
            kept=tally.kept - dropped,
            excluded=dict(sorted(excluded.items())),
        )
    return result


@asset(description="Per catalog: entries read, kept, and excluded by reason")
def source_accounting(
    transitland_atlas: Listing,
    mobility_database: Listing,
    ntd: Listing,
    transitous: Listing,
) -> dict[str, Accounting]:
    result = account(
        {
            "transitland": transitland_atlas,
            "mobilitydatabase": mobility_database,
            "ntd": ntd,
            "transitous": transitous,
        }
    )
    for catalog, counts in result.items():
        log.info(
            "%s: %d read, %d kept, excluded %s",
            catalog,
            counts.read,
            counts.kept,
            counts.excluded,
        )
    return result
