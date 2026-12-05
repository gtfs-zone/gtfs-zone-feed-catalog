"""Mobility Database: the other catalog, and the only source of coordinates.

Two calls' worth of shape worth stating, because both are easy to assume wrong:

- Authentication is a *refresh* token exchanged for a short-lived access token
  at ``POST /v1/tokens/access``. The refresh token is long-lived and secret;
  neither it nor the access token is ever logged.
- ``/v1/gtfs_feeds`` and ``/v1/gtfs_rt_feeds`` return a bare JSON array with
  ``limit``/``offset`` paging and no total in the body, so paging stops on a
  short page. ``limit`` is capped per endpoint by the schema: 2500 for
  ``gtfs_feeds``, 1000 for ``gtfs_rt_feeds``. Over the cap is a 422.
- A single bad record makes the server 500 on every page that contains it,
  even at ``limit=1``. A failing page is split in half until the bad records
  are isolated, and those are skipped and logged.

A realtime feed here is one endpoint that declares which entity types it
carries (``vp``/``tu``/``sa``), not three separate URLs the way DMFR has it, so
every declared role points at the same producer URL. Its ``feed_references``
names the static feeds it describes, which is what ties an MDB realtime row to
its schedule when the two share no URL.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import httpx
from dagster import asset

from gtfs_zone_feed_catalog.catalog import (
    Listing,
    Place,
    Source,
    Tally,
    given,
    make_rows,
)
from gtfs_zone_feed_catalog.settings import settings

if TYPE_CHECKING:
    from collections.abc import Iterator

log = logging.getLogger(__name__)

# Largest ``limit`` each endpoint accepts.
PAGE_SIZES = {"gtfs_feeds": 2500, "gtfs_rt_feeds": 1000}

# GTFS-RT entity type -> the URL role it satisfies.
ENTITY_ROLES = {"vp": "vehicles", "tu": "trip_updates", "sa": "alerts"}

# API fields that describe a feed, carried as given. Never the contact email,
# `latest_dataset` or `reliability_seal`, which change with every dataset, nor
# `locations`, which is derived from the dataset's stops.
FEED_FIELDS = (
    "provider",
    "feed_name",
    "official",
    "seasonal",
    "note",
    "external_ids",
    "related_links",
    "redirects",
)
SOURCE_INFO_FIELDS = (
    "license_id",
    "license_is_spdx",
    "license_tags",
    "license_notes",
    "authentication_info_url",
    "api_key_parameter_name",
    "is_producer_url_unstable",
)


class MobilityDatabaseError(RuntimeError):
    """The catalog refused a call."""


def fetch_access_token(client: httpx.Client, refresh_token: str) -> str:
    response = client.post(
        f"{settings.mobility_db_base_url}/tokens/access",
        json={"refresh_token": refresh_token},
    )
    if response.status_code != httpx.codes.OK:
        # The body echoes nothing secret, but say nothing about the token either.
        raise MobilityDatabaseError(
            f"token exchange failed with HTTP {response.status_code}"
        )
    token = response.json().get("access_token")
    if not token:
        raise MobilityDatabaseError("token exchange returned no access_token")
    return token


def fetch_window(
    client: httpx.Client, url: str, limit: int, offset: int
) -> tuple[list[dict], int, bool]:
    """Rows in ``[offset, offset + limit)``, the count skipped, and end-of-list.

    On a 5xx the window is halved and each half fetched on its own, down to
    single records; a record that still fails alone is skipped.
    """
    response = client.get(url, params={"limit": limit, "offset": offset})
    if response.is_server_error:
        if limit == 1:
            log.warning(
                "skipping %s offset %d: HTTP %d", url, offset, response.status_code
            )
            return [], 1, False
        half = limit // 2
        rows, skipped, exhausted = fetch_window(client, url, half, offset)
        if exhausted:
            return rows, skipped, True
        more, more_skipped, exhausted = fetch_window(
            client, url, limit - half, offset + half
        )
        return rows + more, skipped + more_skipped, exhausted
    response.raise_for_status()
    page = response.json()
    return page, 0, len(page) < limit


def iter_feeds(
    client: httpx.Client, path: str, tally: Tally | None = None
) -> Iterator[dict]:
    url = f"{settings.mobility_db_base_url}/{path}"
    page_size = PAGE_SIZES[path]
    offset = 0
    while True:
        rows, skipped, exhausted = fetch_window(client, url, page_size, offset)
        if skipped == page_size:
            # Every record failed: the API is down, not one bad row.
            raise MobilityDatabaseError(f"{path} failed at every offset from {offset}")
        if tally is not None and skipped:
            tally.read += skipped
            tally.excluded["unreadable"] += skipped
        yield from rows
        if exhausted:
            return
        offset += page_size


def place_of(feed: dict) -> Place:
    """Location and centroid for one feed.

    The bounding box lives on the feed for a GTFS feed and on nothing at all for
    a realtime one, so a realtime row is placed by its location names only
    unless a cross-link later supplies coordinates.
    """
    locations = feed.get("locations") or [{}]
    location = locations[0] or {}
    box = feed.get("bounding_box") or (feed.get("latest_dataset") or {}).get(
        "bounding_box"
    )

    latitude = longitude = None
    bbox = None
    if box and all(
        box.get(k) is not None
        for k in (
            "minimum_latitude",
            "maximum_latitude",
            "minimum_longitude",
            "maximum_longitude",
        )
    ):
        bbox = (
            float(box["minimum_latitude"]),
            float(box["minimum_longitude"]),
            float(box["maximum_latitude"]),
            float(box["maximum_longitude"]),
        )
        latitude = (bbox[0] + bbox[2]) / 2
        longitude = (bbox[1] + bbox[3]) / 2

    return Place(
        country_code=location.get("country_code") or "",
        country=location.get("country") or "",
        subdivision=location.get("subdivision_name") or "",
        municipality=location.get("municipality") or "",
        latitude=latitude,
        longitude=longitude,
        bbox=bbox,
    )


def _name(feed: dict) -> str:
    provider = feed.get("provider") or ""
    feed_name = feed.get("feed_name") or ""
    if provider and feed_name:
        return f"{provider} ({feed_name})"
    return provider or feed_name or feed.get("id", "")


def feed_fields(feed: dict) -> dict[str, Any]:
    """The API fields of `feed` that describe it."""
    fields = given(feed, FEED_FIELDS)
    if source_info := given(feed.get("source_info") or {}, SOURCE_INFO_FIELDS):
        fields["source_info"] = source_info
    return fields


def _common(feed: dict) -> dict[str, Any]:
    source_info = feed.get("source_info") or {}
    return {
        "name": _name(feed),
        "operator_name": feed.get("provider") or "",
        "origin": "mobilitydatabase.org",
        "status": feed.get("status") or "",
        "authentication_type": int(source_info.get("authentication_type") or 0),
        "license_url": source_info.get("license_url") or "",
        "redirects": tuple(
            target
            for redirect in feed.get("redirects") or ()
            if (target := redirect.get("target_id"))
        ),
        "fields": feed_fields(feed),
    }


def _usable(feed: dict, tally: Tally) -> bool:
    tally.read += 1
    if not feed.get("id"):
        tally.exclude("noId")
        return False
    if not (feed.get("source_info") or {}).get("producer_url"):
        tally.exclude("noUrl")
        return False
    tally.kept += 1
    return True


def build_static_sources(
    feeds: Iterator[dict] | list[dict], tally: Tally | None = None
) -> list[Source]:
    tally = tally if tally is not None else Tally()
    rows: list[Source] = []
    for feed in feeds:
        if not _usable(feed, tally):
            continue
        feed_id = feed["id"]
        url = feed["source_info"]["producer_url"]
        place = place_of(feed)
        rows.extend(
            row.with_place(place)
            for row in make_rows(
                catalog="mobilitydatabase",
                id_prefix="md",
                feed_id=feed_id,
                scheduled=url,
                **_common(feed),
            )
        )
    return rows


def build_realtime_sources(
    feeds: Iterator[dict] | list[dict], tally: Tally | None = None
) -> list[Source]:
    tally = tally if tally is not None else Tally()
    rows: list[Source] = []
    for feed in feeds:
        if not _usable(feed, tally):
            continue
        feed_id = feed["id"]
        url = feed["source_info"]["producer_url"]
        # One endpoint, one URL, however many entity types it declares. A feed
        # that declares none is still realtime; it takes the untyped `realtime`
        # role so it is checked rather than silently dropped.
        roles = {
            ENTITY_ROLES[entity]
            for entity in feed.get("entity_types") or []
            if entity in ENTITY_ROLES
        } or {"realtime"}
        place = place_of(feed)
        rows.extend(
            row.with_place(place)
            for row in make_rows(
                catalog="mobilitydatabase",
                id_prefix="md",
                feed_id=feed_id,
                feed_references=tuple(feed.get("feed_references") or ()),
                vehicles=url if "vehicles" in roles else "",
                trip_updates=url if "trip_updates" in roles else "",
                alerts=url if "alerts" in roles else "",
                realtime=url if "realtime" in roles else "",
                **_common(feed),
            )
        )
    return rows


@asset(
    group_name="catalogs",
    description="Mobility Database GTFS and GTFS-RT feeds, as source rows",
)
def mobility_database() -> Listing:
    if not settings.mobility_db_refresh_token:
        # Not a failure: a developer without the token still gets a usable run
        # off the other catalogs.
        log.warning("MOBILITY_DB_REFRESH_TOKEN is unset; skipping the catalog")
        return Listing()

    with httpx.Client(
        timeout=120.0, headers={"User-Agent": settings.check_user_agent}
    ) as client:
        token = fetch_access_token(client, settings.mobility_db_refresh_token)
        client.headers["Authorization"] = f"Bearer {token}"
        tally = Tally()
        rows = build_static_sources(iter_feeds(client, "gtfs_feeds", tally), tally)
        rows += build_realtime_sources(
            iter_feeds(client, "gtfs_rt_feeds", tally), tally
        )

    rows.sort(key=lambda r: r.source_id)
    placed = sum(1 for r in rows if r.place.placed)
    log.info("mobility database: %d source rows, %d placed", len(rows), placed)
    return Listing(rows, tally)
