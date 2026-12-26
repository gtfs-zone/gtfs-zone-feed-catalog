"""The published JSON documents, as pure functions.

Everything here returns bytes or plain data and touches no network, so the
shape of what consumers fetch is testable without a bucket.

``sources.json`` keeps the field names of the old ``public/atlas-feeds.json``
(`rowId`, `feedId`, `name`, `operator_name`, `source`, `scheduledUrl`,
`vehiclesUrl`, `tripUpdatesUrl`, `alertsUrl`) as a compatible subset, so a
consumer moves over by changing where it fetches rather than how it reads. The
new fields sit alongside in snake_case. ``rowId`` values are now namespaced by
catalog (`tl:`, `md:`, `ntd:`, `transitous:`), which is the one deliberate break.

``feeds.json`` is the layer consumers list: one entry per logical feed, which
references its rows by ``rowId``. ``search.json`` is the same feeds cut down to
what a feed picker lists and searches over. ``status.json`` stays per row; a
feed's state is carried on the feed itself.
"""

from __future__ import annotations

import gzip
import hashlib
import html
import json
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from importlib.metadata import version
from typing import TYPE_CHECKING, Any, NamedTuple
from urllib.parse import quote

from gtfs_zone_feed_fetch.divisions import ATTRIBUTION as DIVISIONS_ATTRIBUTION
from gtfs_zone_feed_fetch.divisions import KINDS as DIVISION_KINDS

from gtfs_zone_feed_catalog.assets.feeds import (
    Overlap,
    Side,
    links,
    normalize_agency,
)
from gtfs_zone_feed_catalog.assets.source_overlap import overlap
from gtfs_zone_feed_catalog.assets.transitous import REGION_FILE_BASE
from gtfs_zone_feed_catalog.catalog import ATLAS_URL_KEYS, Place, Source
from gtfs_zone_feed_catalog.licenses import (
    license_fields,
    license_stats,
    row_license,
)
from gtfs_zone_feed_catalog.urls import normalize_url

if TYPE_CHECKING:
    from collections.abc import Mapping

    from gtfs_zone_feed_fetch.store import Stored

    from gtfs_zone_feed_catalog.assets.check_history import SourceStatus
    from gtfs_zone_feed_catalog.assets.feed_contents import FeedContent
    from gtfs_zone_feed_catalog.assets.feeds import Feed
    from gtfs_zone_feed_catalog.assets.source_accounting import Accounting

ARTIFACT_CONTENT_TYPE = "application/json"
INDEX_KEY = "index.html"
MANIFEST_KEY = "manifest.json"
PACKAGE_KEY = "datapackage.json"
PACKAGE_PROFILE = "https://datapackage.org/profiles/2.0/datapackage.json"
PACKAGE_HOMEPAGE = "https://gtfs.zone/data/feed-catalog/"
BASE_URL = "https://data.gtfs.zone"
DOCUMENTATION_URL = (
    "https://github.com/gtfs-zone/gtfs-zone-feed-catalog/blob/main/"
    "docs/architecture.md#artifacts"
)
# This repo, then the library that normalizes the URLs feeds are grouped by and
# reads every schedule's contents.
GENERATORS = ("gtfs-zone-feed-catalog", "gtfs-zone-feed-fetch")
INDEX_CONTENT_TYPE = "text/html; charset=utf-8"
SNAPSHOT_CONTENT_TYPE = "application/gzip"
# Sent with every published object. Bounds how long the CDN and browsers keep
# serving a file after a run replaces it; conditional requests make an expired
# but unchanged copy a 304.
ARTIFACT_CACHE_CONTROL = "public, max-age=600"
SNAPSHOT_PREFIX = "snapshots/"
SNAPSHOT_INDEX_KEY = "snapshots/index.json"
TRANSITLAND_FEED_BASE = "https://www.transit.land/feeds/"
MOBILITYDATABASE_FEED_BASE = "https://mobilitydatabase.org/feeds/"

# Carried at the top of sources.json, feeds.json and manifest.json. The Atlas
# is CC-BY 4.0 and asks for a link; the Mobility Database catalog and
# Transitous' feed lists are CC0; the NTD weblinks are a US government work.
ATTRIBUTION: dict[str, Any] = {
    "catalogs": [
        {
            "name": "Transitland Atlas",
            "url": "https://github.com/transitland/transitland-atlas",
            "license": "CC-BY-4.0",
            "licenseUrl": "https://creativecommons.org/licenses/by/4.0/",
        },
        {
            "name": "Mobility Database",
            "url": "https://mobilitydatabase.org",
            "license": "CC0-1.0",
            "licenseUrl": "https://creativecommons.org/publicdomain/zero/1.0/",
        },
        {
            "name": "National Transit Database (FTA)",
            "url": "https://data.transportation.gov/d/2u7n-ub22",
            "license": "Public Domain U.S. Government",
            "licenseUrl": "https://www.usa.gov/government-works",
        },
        {
            "name": "Transitous",
            "url": "https://github.com/public-transport/transitous",
            "license": "CC0-1.0",
            "licenseUrl": "https://creativecommons.org/publicdomain/zero/1.0/",
        },
    ],
    "feeds": (
        "Each feed's data belongs to its publisher and is licensed on the"
        " publisher's terms: see a row's license_url and a feed's licenses."
    ),
}

# The link for DIVISIONS_ATTRIBUTION, which is text only.
PLACES_CREDIT = {
    "name": "Overture Maps Foundation, from OpenStreetMap contributors",
    "url": "https://docs.overturemaps.org/attribution/",
}

# Each one opens its artifact's row in docs/architecture.md, held by
# tests/test_published_artifacts.py.
RESOURCE_DESCRIPTIONS = {
    "feeds.json": "One entry per logical feed",
    "sources.json": "The raw catalog rows",
    "status.json": "Per-row check facts",
    "search.json": (
        "`feeds.json` cut down, with short keys, to what a feed picker lists"
        " and searches"
    ),
    "places.json": "The places each feed's stations are in",
    "summary.json": "Counts by catalog, kind, state and country",
    "source-stats.json": "Counts per catalog, and of the feeds catalogs share",
    SNAPSHOT_INDEX_KEY: "The dated snapshots of `status.json`, oldest first",
    MANIFEST_KEY: "sha256 and size of the other JSON artifacts",
}


def dumps(payload: object) -> bytes:
    """Compact, key-sorted JSON. Sorted so two equal documents hash equal."""
    return json.dumps(
        payload, separators=(",", ":"), sort_keys=True, ensure_ascii=False
    ).encode()


def sha256(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def side_fields(side: Side) -> dict[str, int]:
    return {
        "segments": side.segments,
        "segmentsFound": side.segments_found,
        "stops": side.stops,
        "stopsFound": side.stops_found,
    }


def overlap_fields(o: Overlap) -> dict[str, Any]:
    """An overlap's keys; `scores` and `counts` (per agency, null when
    unscored) only when an agency was scored."""
    fields: dict[str, Any] = {
        "feedId": o.feed_id,
        "kind": o.kind,
        "agencies": list(o.agencies),
    }
    if any(score is not None for score in o.scores):
        fields["scores"] = [None if x is None else round(x, 3) for x in o.scores]
    if any(sides is not None for sides in o.counts):
        fields["counts"] = [
            None
            if sides is None
            else {"here": side_fields(sides[0]), "there": side_fields(sides[1])}
            for sides in o.counts
        ]
    return fields


def place_fields(place: Place) -> dict[str, Any]:
    """The place keys a row or feed carries; absent rather than empty."""
    fields: dict[str, Any] = {}
    if place.country_code:
        fields["country_code"] = place.country_code
    if place.country:
        fields["country"] = place.country
    if place.subdivision:
        fields["subdivision"] = place.subdivision
    if place.municipality:
        fields["municipality"] = place.municipality
    if place.placed:
        fields["lat"] = round(place.latitude, 5)
        fields["lon"] = round(place.longitude, 5)
    if place.bbox:
        fields["bbox"] = [round(v, 5) for v in place.bbox]
    return fields


def catalog_url(row: Source) -> str | None:
    """The row's page in its catalog."""
    if row.catalog == "transitland":
        return f"{TRANSITLAND_FEED_BASE}{row.feed_id}"
    if row.catalog == "mobilitydatabase":
        kind = "gtfs_rt" if row.kind == "rt" else "gtfs"
        return f"{MOBILITYDATABASE_FEED_BASE}{kind}/{row.feed_id}"
    if row.catalog == "transitous":
        return f"{REGION_FILE_BASE}{row.feed_id.split('/', 1)[0]}.json"
    return None


def source_row(source: Source, status: SourceStatus | None) -> dict[str, Any]:
    row: dict[str, Any] = {
        "rowId": source.source_id,
        "kind": source.kind,
        "feedId": source.feed_id,
        "name": source.name,
        "operator_name": source.operator_name,
        "source": source.origin,
        "catalog": source.catalog,
    }
    for role, url in source.urls.items():
        row[ATLAS_URL_KEYS[role]] = url

    row |= place_fields(source.place)

    if source.same_endpoint_as:
        row["same_endpoint_as"] = list(source.same_endpoint_as)
    if source.status:
        row["feed_status"] = source.status
    if source.authentication_type:
        row["auth"] = source.authentication_type
    if source.license_url:
        row["license_url"] = source.license_url
    if license_ := row_license(source):
        row["license"] = license_
    if source.feed_references:
        row["feed_references"] = list(source.feed_references)
    if source.skip_reason:
        row["skip_reason"] = source.skip_reason
    if source.supersedes_ids:
        row["supersedes_ids"] = list(source.supersedes_ids)
    if source.redirects:
        row["redirects"] = list(source.redirects)
    if source.fields:
        row["fields"] = source.fields
    if status is not None:
        row["state"] = status.state
    return row


def sources_document(
    sources: list[Source], statuses: dict[str, SourceStatus], generated_at: datetime
) -> bytes:
    return dumps(
        {
            "generated_at": generated_at.isoformat(),
            "attribution": ATTRIBUTION,
            "count": len(sources),
            "sources": [source_row(s, statuses.get(s.source_id)) for s in sources],
        }
    )


def feed_since(feed: Feed, statuses: dict[str, SourceStatus]) -> datetime | None:
    """When the feed's state was reached, from its rows' histories.

    Up since its last row came up. Down or partial since the earliest
    still-down row among those filling the roles that make it so: the schedule
    for a down feed that has one, else every down role. Null until the history
    has been written at least once.
    """
    if feed.state == "up":
        sinces = [
            s.since
            for m in feed.members
            if (s := statuses.get(m)) and s.state == "up" and s.since
        ]
        return max(sinces) if sinces else None
    if feed.state not in ("down", "partial"):
        return None
    sinces = [
        s.since
        for m in _state_rows(feed)
        if (s := statuses.get(m)) and s.state == "down" and s.since
    ]
    return min(sinces) if sinces else None


def feed_never_up(feed: Feed, statuses: dict[str, SourceStatus]) -> bool:
    """Down, and no check has ever seen the rows that make it so up."""
    if feed.state != "down":
        return False
    rows = [statuses.get(m) for m in _state_rows(feed)]
    return bool(rows) and all(s and s.state == "down" and s.never_up for s in rows)


def _state_rows(feed: Feed) -> set[str]:
    """The rows filling the roles that make a feed down or partial: the
    schedule for a down feed that has one, else every down role."""
    down = {role for role, state in feed.role_state.items() if state == "down"}
    if feed.state == "down" and "scheduled" in down:
        down = {"scheduled"}
    return {member for member, role in feed.member_roles if role in down}


def feed_content(
    feed: Feed, contents: dict[str, FeedContent] | None
) -> FeedContent | None:
    """The content of the feed's best schedule URL that has one."""
    for url in feed.urls.get("scheduled", ()):
        if content := (contents or {}).get(normalize_url(url) or url):
            return content
    return None


def content_fields(content: FeedContent) -> dict[str, Any]:
    """A feed's `content` in feeds.json: the download outcome and, when ok, a
    compact subset of the zip's facts. Agencies stay on the feed page."""
    facts = content.facts
    service = facts.get("service") or {}
    info = facts.get("feedInfo") or {}
    counts = facts.get("counts") or {}
    fields = {
        "state": content.outcome,
        "since": content.since.isoformat(),
        "checked": content.checked.isoformat(),
        "detail": content.detail,
        "serviceStart": service.get("start"),
        "serviceEnd": service.get("end"),
        "publisher": info.get("publisher"),
        "version": info.get("version"),
        "routes": counts.get("routes"),
        "stops": counts.get("stops"),
        "trips": counts.get("trips"),
        "routeTypes": facts.get("routeTypes"),
    }
    return {key: value for key, value in fields.items() if value not in (None, "")}


def feed_entry(
    feed: Feed,
    statuses: dict[str, SourceStatus],
    contents: dict[str, FeedContent] | None = None,
    rows: dict[str, Source] | None = None,
) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "feedId": feed.feed_id,
        "name": feed.name,
        "members": list(feed.members),
        "state": feed.state,
        "roleState": dict(feed.role_state),
        # role -> URLs, best first. The first is the one to load; its size and
        # Last-Modified are the ones published for a schedule.
        "urls": {role: list(urls) for role, urls in feed.urls.items()},
    }
    if feed.subtitle:
        entry["subtitle"] = feed.subtitle
    if feed.auth_roles:
        entry["auth"] = list(feed.auth_roles)
    if feed.unsupported_roles:
        entry["unsupported"] = list(feed.unsupported_roles)
    if feed.static_bytes is not None:
        entry["staticBytes"] = feed.static_bytes
    if feed.last_modified is not None:
        entry["lastModified"] = feed.last_modified.isoformat()
    if (since := feed_since(feed, statuses)) is not None:
        entry["since"] = since.isoformat()
    if feed_never_up(feed, statuses):
        entry["neverUp"] = True
    if (content := feed_content(feed, contents)) is not None:
        entry["content"] = content_fields(content)
    if feed.agencies:
        # Over every schedule URL, one per normalized name, sorted by it;
        # agencyKeys holds those names in the same order.
        entry["agencies"] = list(feed.agencies)
        entry["agencyKeys"] = [normalize_agency(name) for name in feed.agencies]
        entry["agencyCount"] = len(feed.agencies)
    if feed.overlaps:
        entry["overlaps"] = [overlap_fields(o) for o in feed.overlaps]
    # Feeds this one is linked to but not joined with: schedules its realtime
    # references, realtime that references its schedule, realtime siblings.
    if feed.schedules:
        entry["schedules"] = list(feed.schedules)
    if feed.realtime:
        entry["realtime"] = list(feed.realtime)
    if feed.siblings:
        entry["siblings"] = list(feed.siblings)
    members = [rows[m] for m in feed.members if m in (rows or {})]
    if licenses := sorted({row.license_url for row in members if row.license_url}):
        entry["licenses"] = licenses
    entry |= license_fields(members)
    if links := sorted({url for row in members if (url := catalog_url(row))}):
        entry["catalogLinks"] = links
    return entry | place_fields(feed.place)


def feeds_document(
    feeds: list[Feed],
    statuses: dict[str, SourceStatus],
    generated_at: datetime,
    contents: dict[str, FeedContent] | None = None,
    sources: list[Source] | None = None,
    moved: dict[str, str] | None = None,
) -> bytes:
    """Every feed, and `moved`: {old feed id: the feed its members joined}."""
    rows = {source.source_id: source for source in sources or []}
    return dumps(
        {
            "generated_at": generated_at.isoformat(),
            "attribution": ATTRIBUTION,
            "count": len(feeds),
            "feeds": [feed_entry(feed, statuses, contents, rows) for feed in feeds],
            "moved": dict(sorted((moved or {}).items())),
        }
    )


def status_entries(statuses: dict[str, SourceStatus]) -> dict[str, dict[str, Any]]:
    """The small document a UI polls: reachability and nothing else."""
    entries: dict[str, dict[str, Any]] = {}
    for source_id, status in statuses.items():
        entry: dict[str, Any] = {"state": status.state}
        if status.status_code is not None:
            entry["code"] = status.status_code
        if status.error_class:
            entry["error"] = status.error_class
        if status.final_url:
            entry["final_url"] = status.final_url
        if status.latency_ms is not None:
            entry["latency_ms"] = status.latency_ms
        if status.consecutive_failures:
            entry["failures"] = status.consecutive_failures
        if status.since is not None:
            entry["since"] = status.since.isoformat()
        if status.never_up:
            entry["never_up"] = True
        entries[source_id] = entry
    return entries


def status_document(statuses: dict[str, SourceStatus], generated_at: datetime) -> bytes:
    return dumps(
        {
            "generated_at": generated_at.isoformat(),
            "sources": status_entries(statuses),
        }
    )


def alt_names(
    feed: Feed, rows: list[Source], content: FeedContent | None = None
) -> list[str]:
    """Every other name the feed goes by: its rows', operators' and agencies'."""
    names = {row.name for row in rows} | {row.operator_name for row in rows}
    if content is not None:
        names |= {a.get("name") or "" for a in content.facts.get("agencies") or []}
        names.add((content.facts.get("feedInfo") or {}).get("publisher") or "")
    names -= {"", feed.name}
    return sorted(name for name in names if name.strip())


def place_tags(content: FeedContent | None, place: list[str]) -> list[str]:
    """The countries, regions and municipalities the feed's stations are in,
    from the content report, most stop times first, leaving out the catalog
    place's parts."""
    tags = (content.facts.get("placeTags") if content else None) or {}
    seen = {part.casefold() for part in place}
    found = []
    for tag in [
        *tags.get("countries", []),
        *tags.get("regions", []),
        *tags.get("municipalities", []),
    ]:
        if tag.casefold() not in seen:
            seen.add(tag.casefold())
            found.append(tag)
    return found


def search_entry(
    feed: Feed,
    statuses: dict[str, SourceStatus],
    contents: dict[str, FeedContent] | None = None,
    rows: dict[str, Source] | None = None,
) -> dict[str, Any]:
    """One feed in search.json. Keys are short: the file is fetched whole by
    every app's feed picker. See feed_entry for what each field means."""
    members = [rows[m] for m in feed.members if m in (rows or {})]
    place = feed.place
    content = feed_content(feed, contents)
    entry: dict[str, Any] = {
        "i": feed.feed_id,
        "n": feed.name,
        "st": feed.state,
        "rs": dict(feed.role_state),
        "u": {role: list(urls) for role, urls in feed.urls.items()},
    }
    if feed.subtitle:
        entry["s"] = feed.subtitle
    if names := alt_names(feed, members, content):
        entry["a"] = names
    # Municipality, subdivision, country: what a place search matches and a
    # place line shows.
    if parts := [
        part
        for part in (
            place.municipality,
            place.subdivision,
            place.country or place.country_code,
        )
        if part
    ]:
        entry["p"] = parts
    if tags := place_tags(content, entry.get("p", [])):
        entry["pt"] = tags
    if place.country_code:
        entry["cc"] = place.country_code
    if place.placed:
        entry["ll"] = [round(place.latitude, 5), round(place.longitude, 5)]
    if feed.auth_roles:
        entry["au"] = list(feed.auth_roles)
    if feed.static_bytes is not None:
        entry["b"] = feed.static_bytes
    if feed.last_modified is not None:
        entry["m"] = feed.last_modified.date().isoformat()
    if (since := feed_since(feed, statuses)) is not None:
        entry["since"] = since.date().isoformat()
    if feed_never_up(feed, statuses):
        entry["nu"] = True
    if feed.agencies:
        entry["ac"] = len(feed.agencies)
    if feed.overlaps:
        entry["ov"] = [[o.feed_id, o.kind] for o in feed.overlaps]
    if feed.schedules:
        entry["sc"] = list(feed.schedules)
    return entry


def search_document(
    feeds: list[Feed],
    statuses: dict[str, SourceStatus],
    generated_at: datetime,
    contents: dict[str, FeedContent] | None = None,
    sources: list[Source] | None = None,
) -> bytes:
    rows = {source.source_id: source for source in sources or []}
    return dumps(
        {
            "generated_at": generated_at.isoformat(),
            # Place tags come from Overture's OSM-derived data.
            "attribution": ATTRIBUTION | {"places": DIVISIONS_ATTRIBUTION},
            "count": len(feeds),
            "feeds": [search_entry(f, statuses, contents, rows) for f in feeds],
        }
    )


def places_document(
    feeds: list[Feed],
    generated_at: datetime,
    contents: dict[str, FeedContent] | None = None,
) -> bytes:
    """Every division a feed's stations are in, from the content reports.

    `places` is one table, sorted by kind (largest first), name and Overture
    id; each place has its kind `k`, name `n`, English name `e` and the index
    `p` of its parent when the parent is in the table. Overture ids are left
    out: they would more than double the compressed file. `feeds` maps
    each feed id to the indexes of its places, most stop times first. Keys are
    short: the file is fetched whole by a search on its first query."""
    found: dict[str, dict[str, Any]] = {}
    tagged: dict[str, list[str]] = {}
    for feed in feeds:
        content = feed_content(feed, contents)
        divisions = (content.facts.get("divisions") if content else None) or []
        if divisions:
            tagged[feed.feed_id] = [d["id"] for d in divisions]
            found.update((d["id"], d) for d in divisions)
    ordered = sorted(
        found.values(),
        key=lambda d: (DIVISION_KINDS.index(d["kind"]), d.get("name", ""), d["id"]),
    )
    index = {d["id"]: i for i, d in enumerate(ordered)}
    places = []
    for d in ordered:
        place = {"k": d["kind"], "n": d.get("name", "")}
        if d.get("nameEn"):
            place["e"] = d["nameEn"]
        if d.get("parent") in index:
            place["p"] = index[d["parent"]]
        places.append(place)
    return dumps(
        {
            "generated_at": generated_at.isoformat(),
            "attribution": ATTRIBUTION | {"places": DIVISIONS_ATTRIBUTION},
            "count": len(places),
            "places": places,
            "feeds": {
                feed_id: [index[i] for i in ids] for feed_id, ids in tagged.items()
            },
        }
    )


def summary_document(
    sources: list[Source],
    statuses: dict[str, SourceStatus],
    feeds: list[Feed],
    generated_at: datetime,
    contents: dict[str, FeedContent] | None = None,
) -> bytes:
    by_catalog = Counter(s.catalog for s in sources)
    by_kind = Counter(s.kind for s in sources)
    by_state = Counter(
        getattr(statuses.get(s.source_id), "state", "unknown") for s in sources
    )
    by_country = Counter(s.place.country_code for s in sources if s.place.country_code)
    placed = sum(1 for s in sources if s.place.placed)
    feeds_placed = sum(1 for feed in feeds if feed.place.placed)
    by_content = Counter(
        content.outcome
        for feed in feeds
        if (content := feed_content(feed, contents)) is not None
    )

    return dumps(
        {
            "generated_at": generated_at.isoformat(),
            "total": len(sources),
            "by_catalog": dict(by_catalog),
            "by_kind": dict(by_kind),
            "by_state": dict(by_state),
            "by_country": dict(by_country),
            "placed": placed,
            # Published, not hidden: most of the corpus has no coordinates at
            # all, and a map that silently drops them would be a lie.
            "unplaced": len(sources) - placed,
            "feeds": {
                "total": len(feeds),
                "by_state": dict(Counter(feed.state for feed in feeds)),
                "realtime": sum(1 for feed in feeds if set(feed.urls) - {"scheduled"}),
                "placed": feeds_placed,
                "unplaced": len(feeds) - feeds_placed,
                # Only feeds with a stored or site-built schedule have a content state.
                "by_content": dict(by_content),
            },
        }
    )


# Join evidence counted in source-stats.json, by `feeds.links` kind. The
# static and realtime rows of one catalog entry are one entry, not a join.
EVIDENCE_NAMES = {
    "url": "url",
    "sha": "sha256",
    "clean": "cleanedHash",
    "ref": "reference",
}


def _catalog_stats(
    catalog: str,
    sources: list[Source],
    feeds: list[Feed],
    contents: Mapping[str, FeedContent],
    fetched: Mapping[str, Stored],
    listed: int,
    alone: int,
) -> dict[str, Any]:
    own = [s for s in sources if s.catalog == catalog]
    ids = {s.source_id for s in own}
    urls = {normalize_url(url) or url for s in own if (url := s.urls.get("scheduled"))}
    stored = [fetched[key] for key in sorted(urls) if key in fetched]
    bodies = [entry for entry in stored if entry.key]
    entries: dict[str, list[Source]] = {}
    for s in own:
        entries.setdefault(s.feed_id, []).append(s)
    return {
        "entries": len(entries),
        "feeds": sum(1 for feed in feeds if ids.intersection(feed.members)),
        "scheduleFeeds": listed,
        "onlyHere": alone,
        "fetch": dict(Counter(entry.outcome for entry in stored)),
        "facts": dict(Counter(contents[k].outcome for k in urls if k in contents)),
        "bytes": sum(entry.bytes or 0 for entry in bodies),
        "distinctBytes": sum(
            {entry.sha256: entry.bytes or 0 for entry in bodies}.values()
        ),
        "countries": len({s.place.country_code for s in own if s.place.country_code}),
        "license": license_stats(entries.values()),
    }


def _accounting_stats(counts: Accounting | None) -> dict[str, Any]:
    if counts is None:
        return {}
    return {"read": counts.read, "kept": counts.kept, "excluded": counts.excluded}


def _duplication(
    sources: list[Source], feeds: list[Feed], contents: Mapping[str, FeedContent]
) -> dict[str, Any]:
    """Feeds built from more than one catalog entry, and which evidence joined
    two entries of each. A feed counts once per kind of evidence."""
    entry_of = {s.source_id: (s.catalog, s.feed_id) for s in sources}
    feed_of = {m: feed.feed_id for feed in feeds for m in feed.members}
    per_feed = Counter(
        n
        for feed in feeds
        if (n := len({entry_of[m] for m in feed.members if m in entry_of}))
    )
    joined = {
        (feed_of[members[0]], EVIDENCE_NAMES[key[0]])
        for key, members in links(sources, dict(contents)).items()
        if key[0] in EVIDENCE_NAMES
        and members[0] in feed_of
        and len({entry_of[m] for m in members}) > 1
        and len({feed_of.get(m) for m in members}) == 1
    }
    return {
        "feeds": len(feeds),
        "multiEntry": sum(count for n, count in per_feed.items() if n > 1),
        "byEvidence": dict(sorted(Counter(kind for _, kind in joined).items())),
        "entriesPerFeed": {str(n): per_feed[n] for n in sorted(per_feed)},
    }


def source_stats_document(
    sources: list[Source],
    feeds: list[Feed],
    generated_at: datetime,
    contents: Mapping[str, FeedContent] | None = None,
    fetched: Mapping[str, Stored] | None = None,
    statuses: dict[str, SourceStatus] | None = None,
    accounting: Mapping[str, Accounting] | None = None,
) -> bytes:
    """Per catalog counts, how the catalogs overlap, and how many feeds join
    more than one entry. `fetched` is the schedule bucket's index; `accounting`
    adds each catalog's entries read, kept and excluded."""
    contents = contents or {}
    accounting = accounting or {}
    fetched = fetched or {}
    statuses = statuses or {}
    shared = overlap(sources, feeds, dict(contents))
    rows = {source.source_id: source for source in sources}
    pairs = sorted(set(shared.feeds) | set(shared.urls) | set(shared.bodies))
    return dumps(
        {
            "generated_at": generated_at.isoformat(),
            "catalogs": {
                catalog: _catalog_stats(
                    catalog,
                    sources,
                    feeds,
                    contents,
                    fetched,
                    shared.listed[catalog],
                    shared.alone[catalog],
                )
                | _accounting_stats(accounting.get(catalog))
                for catalog in sorted({s.catalog for s in sources} | set(accounting))
            },
            "combinations": [
                {"catalogs": list(combo), "feeds": n}
                for combo, n in sorted(
                    shared.combos.items(), key=lambda kv: (-kv[1], kv[0])
                )
            ],
            "pairs": [
                {
                    "catalogs": [a, b],
                    "feeds": shared.feeds[a, b],
                    "scheduleUrls": shared.urls[a, b],
                    "bodies": shared.bodies[a, b],
                }
                for a, b in pairs
            ],
            "listings": _listings(
                sources, feeds, dict(contents), statuses, generated_at.date()
            ),
            "duplication": _duplication(sources, feeds, contents),
            "license": license_stats(
                [rows[m] for m in feed.members if m in rows] for feed in feeds
            ),
        }
    )


# A feed's level in source-stats.json `listings`: the first that applies.
LEVELS = ("realtime", "neverUp", "notRead", "readFailed", "ended", "current")


def feed_level(
    feed: Feed,
    statuses: dict[str, SourceStatus],
    contents: dict[str, FeedContent],
    today: date,
) -> str:
    """How far a feed gets: realtime only, a schedule never seen up, up but
    without a content report, a schedule that does not read, service ended
    before `today`, or current."""
    if "scheduled" not in feed.urls:
        return "realtime"
    content = feed_content(feed, contents)
    if content is None:
        return "neverUp" if feed_never_up(feed, statuses) else "notRead"
    if content.outcome != "ok":
        return "readFailed"
    end = ((content.facts.get("service") or {}).get("end")) or ""
    return "ended" if end and end < today.isoformat() else "current"


def _listings(
    sources: list[Source],
    feeds: list[Feed],
    contents: dict[str, FeedContent],
    statuses: dict[str, SourceStatus],
    today: date,
) -> list[dict[str, Any]]:
    """Every feed, realtime-only ones too, by the sorted catalogs among its
    members, with how many reach each level (zero levels left out)."""
    catalog_of = {row.source_id: row.catalog for row in sources}
    levels: dict[tuple[str, ...], Counter[str]] = {}
    for feed in feeds:
        combo = tuple(sorted({catalog_of[m] for m in feed.members if m in catalog_of}))
        if combo:
            levels.setdefault(combo, Counter())[
                feed_level(feed, statuses, contents, today)
            ] += 1
    return [
        {
            "catalogs": list(combo),
            "feeds": counts.total(),
            "levels": {level: counts[level] for level in LEVELS if counts[level]},
        }
        for combo, counts in sorted(
            levels.items(), key=lambda kv: (-kv[1].total(), kv[0])
        )
    ]


def snapshot_payload(statuses: dict[str, SourceStatus]) -> bytes:
    """What a snapshot's identity is hashed over.

    Deliberately excludes the timestamp: a day on which nothing changed must
    hash the same as the day before, or the dedupe never fires.
    """
    return dumps(status_entries(statuses))


def snapshot_body(payload: bytes, generated_at: datetime) -> bytes:
    return gzip.compress(
        dumps(
            {"generated_at": generated_at.isoformat(), "sources": json.loads(payload)}
        ),
        mtime=0,
    )


def snapshot_key(day: date) -> str:
    return f"{SNAPSHOT_PREFIX}{day.isoformat()}.json.gz"


def snapshots_to_delete(
    index: list[dict[str, Any]], today: date, *, daily_days: int, weekly_days: int
) -> list[str]:
    """Which snapshot keys retention drops.

    Dailies in full for ``daily_days``, then one per ISO week out to
    ``weekly_days``, then one per calendar month. The kept one in a period is
    always the oldest, so a kept date never moves once chosen.
    """
    daily_cutoff = today - timedelta(days=daily_days)
    weekly_cutoff = today - timedelta(days=weekly_days)

    kept_periods: set[tuple[str, Any]] = set()
    drop: list[str] = []
    for entry in sorted(index, key=lambda e: e["date"]):
        day = date.fromisoformat(entry["date"])
        if day >= daily_cutoff:
            continue
        period = (
            ("week", day.isocalendar()[:2])
            if day >= weekly_cutoff
            else ("month", (day.year, day.month))
        )
        if period in kept_periods:
            drop.append(entry["key"])
        else:
            kept_periods.add(period)
    return drop


def manifest_document(
    artifacts: dict[str, bytes], generated_at: datetime, run_id: str
) -> bytes:
    """What a consumer polls to decide whether to refetch anything."""
    return dumps(
        {
            "generated_at": generated_at.isoformat(),
            "run_id": run_id,
            "attribution": ATTRIBUTION,
            "artifacts": {
                name: {"sha256": sha256(body), "bytes": len(body)}
                for name, body in sorted(artifacts.items())
            },
        }
    )


def package_document(files: dict[str, bytes], created: datetime) -> bytes:
    """The bucket's Data Package descriptor (https://datapackage.org/standard/),
    read by https://gtfs.zone/data/.

    It carries no licenses: the catalogs' terms differ, and feeds keep their
    publishers'.
    """
    return dumps(
        {
            "$schema": PACKAGE_PROFILE,
            "name": "feed-catalog",
            "id": PACKAGE_HOMEPAGE,
            "title": "Feed catalog",
            "homepage": PACKAGE_HOMEPAGE,
            "created": created.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "sources": [
                {"title": credit["name"], "path": credit["url"]}
                for credit in (*ATTRIBUTION["catalogs"], PLACES_CREDIT)
            ],
            "resources": [
                {
                    "name": path.removesuffix(".json").replace("/", "-"),
                    "path": path,
                    "description": RESOURCE_DESCRIPTIONS[path],
                    "format": "json",
                    "mediatype": ARTIFACT_CONTENT_TYPE,
                    "bytes": len(body),
                    "hash": f"sha256:{sha256(body)}",
                }
                for path, body in sorted(files.items())
            ],
            "gtfs_zone": {
                "index": f"{BASE_URL}/{MANIFEST_KEY}",
                "documentation": DOCUMENTATION_URL,
                "generators": [
                    {
                        "name": name,
                        "version": version(name),
                        "url": f"https://github.com/gtfs-zone/{name}",
                    }
                    for name in GENERATORS
                ],
            },
        }
    )


class BucketObject(NamedTuple):
    key: str
    bytes: int
    last_modified: datetime


def index_document(objects: list[BucketObject], generated_at: datetime) -> bytes:
    """Plain HTML listing every object, grouped by top-level folder."""
    groups: dict[str, list[BucketObject]] = {}
    for obj in sorted(objects, key=lambda o: o.key):
        folder = obj.key.split("/", 1)[0] + "/" if "/" in obj.key else ""
        groups.setdefault(folder, []).append(obj)

    lines = [
        "<!doctype html>",
        '<meta charset="utf-8">',
        "<title>data.gtfs.zone</title>",
        "<h1>data.gtfs.zone</h1>",
        f"<p>Generated {generated_at.isoformat()}. {len(objects)} files, "
        f"{sum(o.bytes for o in objects)} bytes.</p>",
        f'<p><a href="{PACKAGE_KEY}">{PACKAGE_KEY}</a> describes the feed catalog '
        "for programs: when it was published, its main files and its sources.</p>",
    ]
    for folder, members in sorted(groups.items()):
        lines.append(f"<h2>{html.escape(folder or '/')}</h2>")
        lines.append("<table>")
        lines.append("<tr><th>File</th><th>Bytes</th><th>Modified</th></tr>")
        for obj in members:
            href = html.escape(quote(obj.key))
            lines.append(
                f'<tr><td><a href="{href}">{html.escape(obj.key)}</a></td>'
                f"<td>{obj.bytes}</td>"
                f"<td>{obj.last_modified.astimezone(UTC).isoformat()}</td></tr>"
            )
        lines.append("</table>")
    return ("\n".join(lines) + "\n").encode()


def utcnow() -> datetime:
    return datetime.now(UTC)
