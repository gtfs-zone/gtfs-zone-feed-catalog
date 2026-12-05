"""The one row shape every catalog is normalized into.

A row is one *source kind*, not one feed: an agency that publishes both a zip
and a realtime endpoint is two rows, because the consuming apps pin one of each
and must be able to select them separately. That is the same split
``gtfs-zone-web-common/scripts/generate-atlas-data.ts`` made, and the published
``sources.json`` keeps its field names so a consumer can move over without a
rewrite.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field, replace
from typing import Any, Literal

from gtfs_zone_feed_catalog.urls import with_scheme

Kind = Literal["static", "rt"]

# Which URL roles belong to which kind. A static row carries exactly one URL; an
# rt row carries at least one of the realtime roles. `realtime` is an endpoint
# whose entity types the catalog does not declare.
STATIC_ROLES = ("scheduled",)
RT_ROLES = ("vehicles", "trip_updates", "alerts", "realtime")

# Field names the old public/atlas-feeds.json used, by role.
ATLAS_URL_KEYS = {
    "scheduled": "scheduledUrl",
    "vehicles": "vehiclesUrl",
    "trip_updates": "tripUpdatesUrl",
    "alerts": "alertsUrl",
    "realtime": "realtimeUrl",
}


@dataclass(frozen=True, slots=True)
class Place:
    country_code: str = ""
    country: str = ""
    subdivision: str = ""
    municipality: str = ""
    # Centroid of the feed's bounding box. The Mobility Database is the only
    # catalog that carries coordinates at all; DMFR has none.
    latitude: float | None = None
    longitude: float | None = None
    # (min_lat, min_lon, max_lat, max_lon), kept so a map can frame a feed.
    bbox: tuple[float, float, float, float] | None = None

    @property
    def placed(self) -> bool:
        return self.latitude is not None and self.longitude is not None


@dataclass(frozen=True, slots=True)
class Source:
    """One selectable endpoint set, from one catalog."""

    source_id: str
    catalog: Literal["transitland", "mobilitydatabase", "ntd", "transitous"]
    kind: Kind
    # The catalog's own id, unnamespaced: a DMFR onestop id, an mdb-NNNN, an
    # NTD id with a hash of the weblink, or a Transitous <region>/<name>.
    feed_id: str
    name: str
    operator_name: str = ""
    # Where the row came from: the DMFR filename's domain, or the MDB provider.
    origin: str = ""
    # role -> URL.
    urls: dict[str, str] = field(default_factory=dict)
    place: Place = field(default_factory=Place)
    # MDB feed lifecycle: active / deprecated / inactive / development / future.
    status: str = ""
    # MDB source_info.authentication_type, or a DMFR `authorization.type`
    # mapped onto it: 0 is open, 1 and 2 need a key we do not hold, so those
    # endpoints are never checked.
    authentication_type: int = 0
    license_url: str = ""
    # Source ids in *other* catalogs whose normalized download URL matches this
    # one. Not a merge: both rows stay, cross-referenced.
    same_endpoint_as: tuple[str, ...] = ()
    # Realtime only: the catalog feed ids of the static feeds this endpoint
    # describes, an mdb-NNNN or a DMFR onestop id of the same catalog. A
    # Transitous row of either kind instead names the feed it lists in another
    # catalog, as `md:<mdb id>` or `tl:<onestop id>`.
    feed_references: tuple[str, ...] = ()
    # Why the catalog lists the row but does not use it. Such a row is
    # neither checked nor fetched.
    skip_reason: str = ""
    # Transitland: onestop ids of the feeds this one replaces (DMFR
    # `supersedes_ids`).
    supersedes_ids: tuple[str, ...] = ()
    # Mobility Database: the mdb ids that replace this one (`redirects[].
    # target_id`). The row itself stays listed.
    redirects: tuple[str, ...] = ()
    # The fields the catalog gives that describe the entry, under the
    # catalog's own names and as given (see each catalog's FIELDS).
    fields: dict[str, Any] = field(default_factory=dict)

    @property
    def roles(self) -> tuple[str, ...]:
        return STATIC_ROLES if self.kind == "static" else RT_ROLES

    def with_place(self, place: Place) -> Source:
        return replace(self, place=place)

    def with_links(self, links: tuple[str, ...]) -> Source:
        return replace(self, same_endpoint_as=links)


def given(entry: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
    """The `keys` of `entry` that hold a value, as given."""
    return {key: entry[key] for key in keys if entry.get(key) not in (None, "", [], {})}


@dataclass(slots=True)
class Tally:
    """What a catalog builder read: every entry, the entries that made a row,
    and why each other entry made none."""

    read: int = 0
    kept: int = 0
    excluded: Counter[str] = field(default_factory=Counter)

    def exclude(self, reason: str) -> None:
        self.excluded[reason] += 1


@dataclass(frozen=True, slots=True)
class Listing:
    """One catalog's rows, and the tally of the entries they came from."""

    rows: list[Source] = field(default_factory=list)
    tally: Tally = field(default_factory=Tally)


# Source id prefix of the static rows each catalog's feed_references name.
REFERENCE_PREFIXES = {"mobilitydatabase": "md", "transitland": "tl"}


def reference_targets(row: Source, ref: str) -> tuple[str, ...]:
    """The source ids one of `row`'s feed_references may name. A Transitous
    reference names another catalog's feed, whichever kind its rows are."""
    if row.catalog == "transitous":
        return (f"{ref}:static", f"{ref}:rt")
    prefix = REFERENCE_PREFIXES.get(row.catalog)
    return (f"{prefix}:{ref}:static",) if prefix else ()


def make_rows(
    *,
    catalog: str,
    feed_id: str,
    id_prefix: str,
    name: str,
    operator_name: str = "",
    origin: str = "",
    scheduled: str = "",
    vehicles: str = "",
    trip_updates: str = "",
    alerts: str = "",
    realtime: str = "",
    keep_static: bool = False,
    **common: object,
) -> list[Source]:
    """Split one catalog feed into its static and rt rows.

    ``id_prefix`` is the catalog namespace (``tl``, ``md``, ``ntd``,
    ``transitous``). A
    static row's id ends ``:static`` and an rt row's ``:rt`` only where one feed
    can produce both; the Mobility Database gives realtime its own mdb id, so
    it passes the kind suffix it wants in ``feed_id``. With ``keep_static`` the
    static row is made even without a URL.
    """
    # Catalogs carry stray whitespace around URLs, which httpx reads as a
    # relative path, and some URLs without a scheme.
    scheduled, vehicles, trip_updates, alerts, realtime = (
        with_scheme(u.strip())
        for u in (scheduled, vehicles, trip_updates, alerts, realtime)
    )
    base = {
        "catalog": catalog,
        "feed_id": feed_id,
        "name": name,
        "operator_name": operator_name,
        "origin": origin,
        **common,
    }
    rows: list[Source] = []
    if scheduled or keep_static:
        rows.append(
            Source(
                source_id=f"{id_prefix}:{feed_id}:static",
                kind="static",
                urls={"scheduled": scheduled} if scheduled else {},
                **base,  # type: ignore[arg-type]
            )
        )
    rt_urls = {
        role: url
        for role, url in (
            ("vehicles", vehicles),
            ("trip_updates", trip_updates),
            ("alerts", alerts),
            ("realtime", realtime),
        )
        if url
    }
    if rt_urls:
        rows.append(
            Source(
                source_id=f"{id_prefix}:{feed_id}:rt",
                kind="rt",
                urls=rt_urls,
                **base,  # type: ignore[arg-type]
            )
        )
    return rows
