"""Transitland Atlas: the DMFR corpus, one row per source kind.

Ported from ``gtfs-zone-web-common/scripts/generate-atlas-data.ts``, including the part
that is easy to get wrong. The operator index is built in two passes over the
*whole* corpus, because a feed almost never declares ``operators[]`` - the link
runs the other way, from ``operator.associated_feeds[].feed_onestop_id`` back
to the feed, and usually from a different file than the feed lives in. A
per-file index resolves almost nothing. Operators nested in a feed's
``operators[]`` count too, with their own ``associated_feeds``.

The same operator links pair a realtime feed with its schedule: an rt row's
``feed_references`` names the one static feed its operators agree on.

A local checkout is preferred when one is configured: it is ~730 files, and
fetching them one at a time from GitHub is both slow and rude. The cluster has
no checkout and uses the tree API.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

import httpx
from dagster import asset

from gtfs_zone_feed_catalog.catalog import Listing, Source, Tally, given, make_rows
from gtfs_zone_feed_catalog.settings import settings

if TYPE_CHECKING:
    from collections.abc import Iterable

log = logging.getLogger(__name__)

# GBFS is bikeshare discovery, not something a GTFS consumer can load.
USABLE_SPECS = {"gtfs", "gtfs-rt"}
# DMFR `authorization.type` as the Mobility Database's authentication_type: 2
# for a key in a header, 1 for any other kind of key.
HEADER_AUTH = "header"

CONCURRENCY = 8

# DMFR fields that describe a feed, its URLs and its operator, carried as
# given. `authorization` holds no key, only how one is sent.
FEED_FIELDS = ("name", "description", "languages", "license", "tags")
AUTHORIZATION_FIELDS = ("type", "param_name", "info_url")
URL_FIELDS = ("static_historic", "static_planned")
OPERATOR_FIELDS = ("onestop_id", "name", "short_name", "website", "tags")

# A onestop id's second dash-segment is a geohash when there is one.
GEOHASH_SEGMENT = re.compile(r"^[0-9bcdefghjkmnpqrstuvwxyz]{1,6}$")


def origin_from_filename(path: str) -> str:
    """``feeds/511.org.dmfr.json`` -> ``511.org``. The domain is search context."""
    name = path.rsplit("/", 1)[-1]
    for suffix in (".dmfr.json", ".json"):
        if name.endswith(suffix):
            return name[: -len(suffix)]
    return name


def humanize_feed_id(feed_id: str) -> str:
    """A readable name for a feed no operator resolves.

    ``f-9q8-samtrans`` -> ``samtrans``; ``f-columbia~county~public~transportation``
    -> ``columbia county public transportation``. The geohash segment is dropped
    only when a third segment remains, so a genuinely short name is not eaten.
    """
    segments = feed_id.split("-")
    if segments and segments[0] == "f":
        segments.pop(0)
    if len(segments) > 1 and GEOHASH_SEGMENT.match(segments[0]):
        segments.pop(0)
    return "-".join(segments).replace("~", " ").replace("_", " ").strip()


def _operators(dmfr: dict) -> list[tuple[dict, str | None]]:
    """Every operator in a document with the feed it is nested in, if any.

    Top-level operators come first, so they claim a feed before nested ones.
    """
    found: list[tuple[dict, str | None]] = [
        (op, None) for op in dmfr.get("operators") or []
    ]
    for feed in dmfr.get("feeds") or []:
        found += [(op, feed.get("id")) for op in feed.get("operators") or []]
    return found


def _associated(op: dict) -> list[str]:
    return [
        feed_id
        for assoc in op.get("associated_feeds") or []
        if (feed_id := assoc.get("feed_onestop_id"))
    ]


def build_operator_index(docs: Iterable[tuple[str, dict]]) -> dict[str, dict]:
    """Operator per feed onestop id, resolved across the whole corpus."""
    docs = list(docs)
    by_onestop_id: dict[str, dict] = {}
    by_feed_id: dict[str, dict] = {}

    for _origin, dmfr in docs:
        for op, _parent in _operators(dmfr):
            # A bare reference ({"onestop_id": ...}) does not replace a full one.
            if (onestop_id := op.get("onestop_id")) and (
                onestop_id not in by_onestop_id or len(op) > 1
            ):
                by_onestop_id[onestop_id] = op
            for feed_onestop_id in _associated(op):
                # First operator to claim a feed wins; later files do not clobber.
                by_feed_id.setdefault(feed_onestop_id, op)

    # Second pass for the minority of feeds that do declare operators[].
    for _origin, dmfr in docs:
        for feed in dmfr.get("feeds") or []:
            feed_id = feed.get("id")
            if not feed_id or feed_id in by_feed_id:
                continue
            operators = feed.get("operators") or []
            op_id = operators[0].get("onestop_id") if operators else None
            if op_id and (op := by_onestop_id.get(op_id)):
                by_feed_id[feed_id] = op

    return by_feed_id


def build_static_references(docs: Iterable[tuple[str, dict]]) -> dict[str, str]:
    """The schedule each realtime feed describes, by onestop id.

    An operator's feeds are its ``associated_feeds`` plus the feed it is nested
    in, gathered across the corpus. Only an operator with exactly one schedule
    names one, since a second is usually a regional aggregate; and a realtime
    feed whose operators name different schedules gets none.
    """
    docs = list(docs)
    specs: dict[str, str] = {}
    feeds_by_operator: dict[str, set[str]] = {}

    for _origin, dmfr in docs:
        for feed in dmfr.get("feeds") or []:
            if feed_id := feed.get("id"):
                specs.setdefault(feed_id, feed.get("spec", "gtfs"))
        for op, parent in _operators(dmfr):
            if not (onestop_id := op.get("onestop_id")):
                continue
            members = feeds_by_operator.setdefault(onestop_id, set())
            members.update(_associated(op))
            if parent:
                members.add(parent)

    targets: dict[str, set[str]] = {}
    for members in feeds_by_operator.values():
        schedules = [f for f in members if specs.get(f) == "gtfs"]
        if len(schedules) != 1:
            continue
        for feed_id in members:
            if specs.get(feed_id) == "gtfs-rt":
                targets.setdefault(feed_id, set()).add(schedules[0])

    return {rt: next(iter(s)) for rt, s in targets.items() if len(s) == 1}


def auth_type(feed: dict) -> int:
    kind = (feed.get("authorization") or {}).get("type") or ""
    return 2 if kind == HEADER_AUTH else 1 if kind else 0


def feed_fields(feed: dict, op: dict) -> dict:
    """The DMFR fields of `feed` and its operator `op` that describe it."""
    fields = given(feed, FEED_FIELDS)
    if authorization := given(feed.get("authorization") or {}, AUTHORIZATION_FIELDS):
        fields["authorization"] = authorization
    if urls := given(feed.get("urls") or {}, URL_FIELDS):
        fields["urls"] = urls
    if operator := given(op, OPERATOR_FIELDS):
        fields["operator"] = operator
    return fields


def build_sources(
    docs: Iterable[tuple[str, dict]], tally: Tally | None = None
) -> list[Source]:
    tally = tally if tally is not None else Tally()
    docs = list(docs)
    operators_by_feed_id = build_operator_index(docs)
    static_by_rt = build_static_references(docs)
    rows: list[Source] = []
    seen: set[str] = set()

    for origin, dmfr in docs:
        for feed in dmfr.get("feeds") or []:
            tally.read += 1
            feed_id = feed.get("id")
            spec = feed.get("spec", "gtfs")
            if not feed_id:
                tally.exclude("noId")
                continue
            if spec not in USABLE_SPECS:
                tally.exclude(f"spec:{spec}")
                continue

            urls = feed.get("urls") or {}
            op = operators_by_feed_id.get(feed_id) or {}
            license_url = (feed.get("license") or {}).get("url", "")

            made = make_rows(
                catalog="transitland",
                id_prefix="tl",
                feed_id=feed_id,
                name=op.get("short_name")
                or op.get("name")
                or humanize_feed_id(feed_id),
                operator_name=op.get("name") or op.get("short_name") or "",
                origin=origin,
                scheduled=urls.get("static_current", ""),
                vehicles=urls.get("realtime_vehicle_positions", ""),
                trip_updates=urls.get("realtime_trip_updates", ""),
                alerts=urls.get("realtime_alerts", ""),
                license_url=license_url,
                supersedes_ids=tuple(feed.get("supersedes_ids") or ()),
                authentication_type=auth_type(feed),
                fields=feed_fields(feed, op),
                # A schedule listed only by `static_historic` URLs is a row
                # with no URL: listed, never checked or fetched.
                keep_static=spec == "gtfs" and bool(urls.get("static_historic")),
            )
            if not made:
                tally.exclude("noUrl")
                continue
            # The corpus repeats a feed id across files often enough to matter.
            new = [row for row in made if row.source_id not in seen]
            if not new:
                tally.exclude("repeated")
                continue
            tally.kept += 1
            for row in new:
                seen.add(row.source_id)
                if row.kind == "rt" and (target := static_by_rt.get(feed_id)):
                    row = replace(row, feed_references=(target,))
                rows.append(row)

    rows.sort(key=lambda r: r.source_id)
    return rows


def read_local(atlas_path: str) -> list[tuple[str, dict]]:
    feeds_dir = Path(atlas_path) / "feeds"
    docs: list[tuple[str, dict]] = []
    for path in sorted(feeds_dir.rglob("*.json")):
        try:
            docs.append((origin_from_filename(path.name), json.loads(path.read_text())))
        except (OSError, json.JSONDecodeError):
            # One malformed file must not cost the whole corpus.
            log.warning("skipping unreadable DMFR file %s", path.name)
    return docs


async def _fetch_remote() -> list[tuple[str, dict]]:
    repo = settings.transitland_atlas_repo
    ref = settings.transitland_atlas_ref
    headers = {"Accept": "application/json", "User-Agent": settings.check_user_agent}

    async with httpx.AsyncClient(headers=headers, timeout=60.0) as client:
        tree = (
            (
                await client.get(
                    f"https://api.github.com/repos/{repo}/git/trees/{ref}?recursive=1"
                )
            )
            .raise_for_status()
            .json()
        )
        paths = [
            item["path"]
            for item in tree.get("tree", [])
            if item.get("type") == "blob"
            and item["path"].startswith("feeds/")
            and item["path"].endswith(".json")
        ]

        limit = asyncio.Semaphore(CONCURRENCY)

        async def one(path: str) -> tuple[str, dict]:
            async with limit:
                url = f"https://raw.githubusercontent.com/{repo}/{ref}/{path}"
                try:
                    response = await client.get(url)
                    response.raise_for_status()
                    return origin_from_filename(path), response.json()
                except (httpx.HTTPError, json.JSONDecodeError):
                    log.warning("skipping unreadable DMFR file %s", path)
                    return origin_from_filename(path), {}

        return list(await asyncio.gather(*(one(p) for p in paths)))


@asset(
    group_name="catalogs", description="Transitland Atlas DMFR corpus, as source rows"
)
def transitland_atlas() -> Listing:
    path = settings.transitland_atlas_path
    if path and (Path(path) / "feeds").is_dir():
        log.info("reading the DMFR corpus from %s", path)
        docs = read_local(path)
    else:
        log.info("fetching the DMFR corpus from GitHub")
        docs = asyncio.run(_fetch_remote())

    tally = Tally()
    sources = build_sources(docs, tally)
    log.info("transitland: %d documents, %d source rows", len(docs), len(sources))
    return Listing(sources, tally)
