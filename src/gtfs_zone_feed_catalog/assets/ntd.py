"""The FTA National Transit Database's GTFS weblinks, as static source rows.

Every NTD reporter with fixed-route service submits a public GTFS weblink, and
FTA publishes them as the "General Transit Feed Specification Weblinks"
dataset on data.transportation.gov. It is read with one bare GET of the SODA3
view endpoint, which returns every record anonymously; a SoQL query or paging
parameters there answer 403 without an app token. ``NTD_APP_TOKEN`` is sent as
``X-App-Token`` when set.

The dataset has one record per agency x mode x type of service, and mode and
type of service do not change the URL, so records collapse to one row per
(NTD id, normalized weblink). The NTD id names an agency, not a feed, and some
agencies list several weblinks, so a row's feed id is the NTD id plus a short
hash of the normalized URL: stable while the URL is, and a changed URL is a
new endpoint anyway.

A catalog that cannot be fetched yields no rows rather than failing the run;
the rows' feeds keep their ids for the absent-retention window.
"""

import hashlib
import logging
from typing import Any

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
from gtfs_zone_feed_catalog.urls import normalize_url

log = logging.getLogger(__name__)

ORIGIN = "FTA National Transit Database"

# Record fields that describe the agency and its service, carried as given.
# Not the validation dates or flags, which change with each NTD cycle.
AGENCY_FIELDS = (
    "agency_name",
    "agency_id",
    "reporter_type",
    "organization_type",
    "uza_name",
    "uace_code",
    "primary_uza_population",
    "agency_voms",
    "weblink_justification",
)
# Fields that differ between the records one row folds: a list of the
# distinct values, in record order.
MODE_FIELDS = ("mode", "mode_name", "tos")

# USPS codes the dataset uses, to the full names the Mobility Database uses as
# its subdivision_name.
STATES = {
    "AK": "Alaska",
    "AL": "Alabama",
    "AR": "Arkansas",
    "AS": "American Samoa",
    "AZ": "Arizona",
    "CA": "California",
    "CO": "Colorado",
    "CT": "Connecticut",
    "DC": "District of Columbia",
    "DE": "Delaware",
    "FL": "Florida",
    "GA": "Georgia",
    "GU": "Guam",
    "HI": "Hawaii",
    "IA": "Iowa",
    "ID": "Idaho",
    "IL": "Illinois",
    "IN": "Indiana",
    "KS": "Kansas",
    "KY": "Kentucky",
    "LA": "Louisiana",
    "MA": "Massachusetts",
    "MD": "Maryland",
    "ME": "Maine",
    "MI": "Michigan",
    "MN": "Minnesota",
    "MO": "Missouri",
    "MP": "Northern Mariana Islands",
    "MS": "Mississippi",
    "MT": "Montana",
    "NC": "North Carolina",
    "ND": "North Dakota",
    "NE": "Nebraska",
    "NH": "New Hampshire",
    "NJ": "New Jersey",
    "NM": "New Mexico",
    "NV": "Nevada",
    "NY": "New York",
    "OH": "Ohio",
    "OK": "Oklahoma",
    "OR": "Oregon",
    "PA": "Pennsylvania",
    "PR": "Puerto Rico",
    "RI": "Rhode Island",
    "SC": "South Carolina",
    "SD": "South Dakota",
    "TN": "Tennessee",
    "TX": "Texas",
    "UT": "Utah",
    "VA": "Virginia",
    "VI": "U.S. Virgin Islands",
    "VT": "Vermont",
    "WA": "Washington",
    "WI": "Wisconsin",
    "WV": "West Virginia",
    "WY": "Wyoming",
}


def agency_name(name: str) -> str:
    """The agency's name, its "dba" name in place of the legal one."""
    name = name.strip()
    _, dba, alias = name.partition(", dba:")
    return alias.strip() if dba and alias.strip() else name


def weblink(record: dict[str, Any]) -> str:
    """The record's weblink, which SODA3 types as ``{"url": ...}``."""
    link = record.get("weblink")
    if isinstance(link, dict):
        link = link.get("url")
    return (link or "").strip() if isinstance(link, str) else ""


def place_of(record: dict[str, Any]) -> Place:
    state = (record.get("state") or "").strip().upper()
    return Place(
        country_code="US",
        country="United States",
        subdivision=STATES.get(state, state),
        municipality=(record.get("city") or "").strip(),
    )


def add_modes(fields: dict[str, Any], record: dict[str, Any]) -> None:
    """Add `record`'s mode fields to the lists in `fields`."""
    for key, value in given(record, MODE_FIELDS).items():
        values = fields.setdefault(key, [])
        if value not in values:
            values.append(value)


def build_sources(
    records: list[dict[str, Any]], tally: Tally | None = None
) -> list[Source]:
    tally = tally if tally is not None else Tally()
    rows: dict[str, Source] = {}
    for record in records:
        tally.read += 1
        ntd_id = (record.get("ntd_id") or "").strip()
        url = weblink(record)
        if not ntd_id:
            tally.exclude("noId")
            continue
        if not url:
            tally.exclude("noUrl")
            continue
        # A weblink that is not http(s) is kept as given; checks mark it
        # unsupported_url.
        key = normalize_url(url) or url
        feed_id = f"{ntd_id}-{hashlib.sha256(key.encode()).hexdigest()[:6]}"
        if feed_id in rows:
            # One record per reporting mode: the same agency and weblink again.
            tally.exclude("repeated")
            add_modes(rows[feed_id].fields, record)
            continue
        tally.kept += 1
        name = agency_name(record.get("agency_name") or "") or ntd_id
        fields = given(record, AGENCY_FIELDS)
        add_modes(fields, record)
        for row in make_rows(
            catalog="ntd",
            id_prefix="ntd",
            feed_id=feed_id,
            name=name,
            operator_name=name,
            origin=ORIGIN,
            scheduled=url,
            place=place_of(record),
            fields=fields,
        ):
            rows[feed_id] = row
    if tally.excluded:
        log.info("ntd: excluded %s", dict(sorted(tally.excluded.items())))
    return sorted(rows.values(), key=lambda row: row.source_id)


def fetch_records(client: httpx.Client, url: str) -> list[dict[str, Any]]:
    response = client.get(url)
    if response.status_code in (httpx.codes.UNAUTHORIZED, httpx.codes.FORBIDDEN):
        log.warning(
            "ntd: HTTP %d; set NTD_APP_TOKEN if Socrata now requires one",
            response.status_code,
        )
    response.raise_for_status()
    records = response.json()
    if not isinstance(records, list):
        raise ValueError(f"expected a JSON array, got {type(records).__name__}")
    return records


@asset(
    group_name="catalogs",
    description="FTA National Transit Database GTFS weblinks, as source rows",
)
def ntd() -> Listing:
    url = settings.ntd_weblinks_url
    if not url:
        log.warning("NTD_WEBLINKS_URL is unset; skipping the catalog")
        return Listing()
    headers = {"User-Agent": settings.check_user_agent}
    if settings.ntd_app_token:
        headers["X-App-Token"] = settings.ntd_app_token
    try:
        with httpx.Client(
            headers=headers,
            timeout=settings.check_timeout_seconds,
            follow_redirects=True,
        ) as client:
            records = fetch_records(client, url)
    except (httpx.HTTPError, ValueError) as exc:
        log.warning("ntd catalog unavailable: %s", exc)
        return Listing()
    tally = Tally()
    rows = build_sources(records, tally)
    log.info("ntd: %d records, %d source rows", len(records), len(rows))
    return Listing(rows, tally)
