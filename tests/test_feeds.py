"""Logical feeds: grouping rules, names, states and sticky ids."""

from dataclasses import replace
from datetime import UTC, datetime

from gtfs_zone_feed_fetch.fingerprint import AgencyFingerprint, FeedFingerprint
from sqlalchemy import select

from gtfs_zone_feed_catalog.assets.check_history import DOWN, UNKNOWN, UP, fold, record
from gtfs_zone_feed_catalog.assets.endpoint_checks import CheckResult
from gtfs_zone_feed_catalog.assets.feed_contents import FeedContent
from gtfs_zone_feed_catalog.assets.feeds import (
    CONTAINED_IN,
    CONTAINS,
    PARTIAL,
    SHARES,
    Feed,
    Overlap,
    Side,
    assign_ids,
    build_feeds,
    feed_state,
    group,
    load_existing,
    load_moved,
    moved_to,
    normalize_agency,
    persist,
)
from gtfs_zone_feed_catalog.catalog import Place, Source
from gtfs_zone_feed_catalog.history.models import FeedMember, FeedRecord
from gtfs_zone_feed_catalog.urls import rt_sibling_key

NOW = datetime(2026, 9, 1, tzinfo=UTC)


def row(source_id: str, kind: str = "rt", **urls: str) -> Source:
    catalog, feed_id, _ = source_id.split(":")
    return Source(
        source_id=source_id,
        catalog={
            "tl": "transitland",
            "md": "mobilitydatabase",
            "ntd": "ntd",
            "transitous": "transitous",
        }[catalog],
        kind=kind,
        feed_id=feed_id,
        name=source_id,
        urls=urls,
    )


def ok(url: str, **facts) -> CheckResult:
    return CheckResult(url=url, ok=True, checked_at=NOW, status_code=200, **facts)


def failed(url: str) -> CheckResult:
    return CheckResult(
        url=url, ok=False, checked_at=NOW, status_code=500, error_class="http_5xx"
    )


def ids(groups: list[list[Source]]) -> list[list[str]]:
    return [[r.source_id for r in g] for g in groups]


def test_split_rt_endpoints_on_one_path_become_one_feed():
    rows = [
        row("md:mdb-1:rt", vehicles="https://rt.example.org/x/vehicles"),
        row("md:mdb-2:rt", trip_updates="https://rt.example.org/x/trips"),
        row("md:mdb-3:rt", alerts="https://rt.example.org/x/alerts"),
    ]
    feeds = build_feeds(rows, {}, {})
    assert len(feeds) == 1
    assert set(feeds[0].urls) == {"vehicles", "trip_updates", "alerts"}


def test_rt_sibling_key_ignores_case_separators_and_extension():
    assert rt_sibling_key("https://x.org/rt/VehiclePositions.pb") == (
        rt_sibling_key("https://x.org/rt/trip_updates")
    )
    assert rt_sibling_key("https://x.org/rt/Alerts.json") == "https://x.org/rt"
    assert rt_sibling_key("https://x.org/rt/feed.pb") == ""


def test_rt_endpoints_told_apart_by_query_stay_apart():
    rows = [
        row("md:mdb-1:rt", vehicles="https://rt.example.org/vehicles?agency=a"),
        row("md:mdb-2:rt", vehicles="https://rt.example.org/trips?agency=b"),
    ]
    assert len(group(rows)) == 2


def test_mdb_static_and_rt_linked_by_feed_references_become_one_feed():
    static = row("md:mdb-10:static", kind="static", scheduled="https://a.org/g.zip")
    rt = Source(
        source_id="md:mdb-11:rt",
        catalog="mobilitydatabase",
        kind="rt",
        feed_id="mdb-11",
        name="B",
        urls={"vehicles": "https://b.org/vp"},
        feed_references=("mdb-10",),
    )
    unrelated = row("md:mdb-12:rt", vehicles="https://c.org/vp")
    assert ids(group([static, rt, unrelated])) == [
        ["md:mdb-10:static", "md:mdb-11:rt"],
        ["md:mdb-12:rt"],
    ]


def test_transitland_static_and_rt_linked_by_feed_references_become_one_feed():
    static = row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip")
    rt = replace(
        row("tl:f-a~rt:rt", vehicles="https://b.org/vp"), feed_references=("f-a",)
    )
    dangling = replace(
        row("tl:f-c~rt:rt", vehicles="https://c.org/vp"), feed_references=("f-c",)
    )
    assert ids(group([static, rt, dangling])) == [
        ["tl:f-a:static", "tl:f-a~rt:rt"],
        ["tl:f-c~rt:rt"],
    ]


def test_catalogs_sharing_a_url_and_one_feed_split_in_two_are_one_feed():
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip"),
        row("tl:f-a:rt", vehicles="https://a.org/rt/feed"),
        row("md:mdb-1:static", kind="static", scheduled="HTTPS://A.org:443/g.zip"),
    ]
    assert len(group(rows)) == 1


def test_catalogs_listing_a_url_as_http_and_https_are_one_feed():
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip"),
        row("md:mdb-1:static", kind="static", scheduled="http://a.org/g.zip"),
    ]
    assert len(group(rows)) == 1


def test_catalogs_listing_a_url_with_and_without_www_are_one_feed():
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://www.a.org/g.zip"),
        row("md:mdb-1:static", kind="static", scheduled="http://a.org/g.zip"),
    ]
    assert len(group(rows)) == 1


def content(url: str, sha256: str = "", outcome: str = "ok", **facts) -> FeedContent:
    return FeedContent(
        url=url,
        outcome=outcome,
        checked=NOW.date(),
        since=NOW.date(),
        sha256=sha256,
        facts=facts,
    )


def test_byte_identical_schedules_at_different_urls_are_one_feed():
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://s3.example.org/a.zip"),
        row("md:mdb-1:static", kind="static", scheduled="http://a.org/g.zip"),
    ]
    same = {
        "https://s3.example.org/a.zip": content("https://s3.example.org/a.zip", "ab"),
        "http://a.org/g.zip": content("http://a.org/g.zip", "ab"),
    }
    assert len(group(rows, same)) == 1
    assert len(group(rows)) == 2


def test_failed_or_unhashed_downloads_do_not_link():
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://s3.example.org/a.zip"),
        row("md:mdb-1:static", kind="static", scheduled="http://a.org/g.zip"),
    ]
    failed_both = {
        url: content(url, "ab", outcome="not_zip")
        for url in ("https://s3.example.org/a.zip", "http://a.org/g.zip")
    }
    unhashed = {
        url: content(url)
        for url in ("https://s3.example.org/a.zip", "http://a.org/g.zip")
    }
    assert len(group(rows, failed_both)) == 2
    assert len(group(rows, unhashed)) == 2


def test_identical_zips_link_whether_or_not_they_read():
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://s3.example.org/a.zip"),
        row("md:mdb-1:static", kind="static", scheduled="http://a.org/g.zip"),
    ]
    unreadable = {
        url: content(url, "ab", outcome="missing_files")
        for url in ("https://s3.example.org/a.zip", "http://a.org/g.zip")
    }
    assert len(group(rows, unreadable)) == 1


def test_two_feeds_joined_again_take_the_lower_id():
    existing = {"f-b": {"md:mdb-1:static"}, "f-a": {"tl:f-a:static"}}
    assert assign_ids([["md:mdb-1:static", "tl:f-a:static"]], existing) == ["f-a"]


def test_name_prefers_an_operator_then_a_provider_then_the_agency():
    tl = row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip")
    md = row("md:mdb-1:static", kind="static", scheduled="https://a.org/g.zip")
    ntd = row("ntd:a:static", kind="static", scheduled="https://a.org/g.zip")
    # No operator or provider anywhere: a Mobility Database name, then any.
    assert build_feeds([tl, ntd], {}, {})[0].name == "ntd:a:static"
    assert build_feeds([tl, md, ntd], {}, {})[0].name == "md:mdb-1:static"

    content = FeedContent(
        url="https://a.org/g.zip",
        outcome="ok",
        checked=NOW.date(),
        since=NOW.date(),
        facts={"agencies": [{"name": "A Transit"}]},
    )
    contents = {"https://a.org/g.zip": content}
    assert build_feeds([tl, md], {}, {}, contents)[0].name == "A Transit"

    provided = replace(md, name="Metro (Bus)", operator_name="Metro")
    (feed,) = build_feeds([tl, provided], {}, {}, contents)
    assert (feed.name, feed.subtitle) == ("Metro", "Bus")

    operated = replace(tl, name="MTA", operator_name="Metro Transit Authority")
    assert build_feeds([operated, provided], {}, {}, contents)[0].name == "MTA"


def test_an_ntd_agency_ranks_after_the_schedule_and_before_row_names():
    tl = row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip")
    md = row("md:mdb-1:static", kind="static", scheduled="https://a.org/g.zip")
    ntd = replace(
        row("ntd:00001-abcdef:static", kind="static", scheduled="https://a.org/g.zip"),
        name="King County",
        operator_name="King County",
    )
    assert build_feeds([tl, md, ntd], {}, {})[0].name == "King County"

    content = FeedContent(
        url="https://a.org/g.zip",
        outcome="ok",
        checked=NOW.date(),
        since=NOW.date(),
        facts={"agencies": [{"name": "King County Metro"}]},
    )
    contents = {"https://a.org/g.zip": content}
    assert build_feeds([tl, ntd], {}, {}, contents)[0].name == "King County Metro"


def test_ntd_agencies_sharing_a_weblink_are_one_feed_with_a_text_place():
    place = Place(country_code="US", country="United States", subdivision="CA")
    rows = [
        row("ntd:1-aaaaaa:static", kind="static", scheduled="https://a.org/g.zip"),
        row("ntd:2-aaaaaa:static", kind="static", scheduled="https://a.org/g.zip"),
        row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip"),
    ]
    rows[0] = rows[0].with_place(place)
    (feed,) = build_feeds(rows, {}, {})
    assert len(feed.members) == 3
    assert feed.place == place


def test_coordinates_come_from_any_placed_member():
    place = Place(country_code="US", latitude=1.0, longitude=2.0)
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip"),
        row("md:mdb-1:rt", vehicles="https://a.org/rt/vehicles").with_place(place),
    ]
    rows.append(row("tl:f-a:rt", vehicles="https://a.org/rt/alerts"))
    assert build_feeds(rows, {}, {})[0].place == place


def test_role_state_is_usable_when_any_url_answers():
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://a.org/old.zip"),
        row("tl:f-a:rt", vehicles="https://a.org/rt/vehicles"),
        Source(
            source_id="md:mdb-1:static",
            catalog="mobilitydatabase",
            kind="static",
            feed_id="mdb-1",
            name="A",
            urls={"scheduled": "https://a.org/new.zip"},
        ),
        Source(
            source_id="md:mdb-2:rt",
            catalog="mobilitydatabase",
            kind="rt",
            feed_id="mdb-2",
            name="A",
            urls={"vehicles": "https://a.org/rt/vehicles"},
            feed_references=("mdb-1",),
        ),
    ]
    results = {
        "https://a.org/old.zip": failed("https://a.org/old.zip"),
        "https://a.org/new.zip": ok(
            "https://a.org/new.zip", content_length=2048, last_modified=NOW
        ),
        "https://a.org/rt/vehicles": ok("https://a.org/rt/vehicles"),
    }
    (feed,) = build_feeds(rows, results, {})
    assert feed.role_state == {"scheduled": UP, "vehicles": UP}
    # A dead duplicate does not take the feed down while another URL answers.
    assert feed.state == UP
    # The size comes from the schedule that answers, not the dead one.
    assert feed.static_bytes == 2048
    assert feed.last_modified == NOW


def test_a_feed_with_nothing_checked_is_unknown():
    (feed,) = build_feeds([row("transitous:a:rt", vehicles="/amtrak/vp.pb")], {}, {})
    assert feed.state == UNKNOWN
    assert feed.role_state == {"vehicles": UNKNOWN}


def test_the_schedule_leads_the_feed_state():
    assert feed_state({"scheduled": UP, "vehicles": UP}) == UP
    assert feed_state({"scheduled": UP, "vehicles": DOWN}) == PARTIAL
    assert feed_state({"scheduled": UP, "vehicles": UNKNOWN}) == UP
    assert feed_state({"scheduled": DOWN, "vehicles": UP}) == DOWN
    # Without a checked schedule the realtime roles decide.
    assert feed_state({"vehicles": UP, "alerts": DOWN}) == PARTIAL
    assert feed_state({"vehicles": DOWN}) == DOWN
    assert feed_state({"scheduled": UNKNOWN, "vehicles": UP}) == UP
    assert feed_state({}) == UNKNOWN


def test_one_dead_realtime_duplicate_leaves_the_feed_up():
    # Two catalogs list the same trip updates, one with a typo in the URL.
    rows = [
        row("md:mdb-1:static", kind="static", scheduled="https://a.org/g.zip"),
        row("md:mdb-2:rt", trip_updates="https://a.org/TripUpdate.pb"),
        row("md:mdb-3:rt", trip_updates="https://a.org/TripUpdate.pbb"),
    ]
    rows = [replace(r, feed_references=("mdb-1",)) for r in rows]
    results = {
        "https://a.org/g.zip": ok("https://a.org/g.zip"),
        "https://a.org/TripUpdate.pb": ok("https://a.org/TripUpdate.pb"),
        "https://a.org/TripUpdate.pbb": failed("https://a.org/TripUpdate.pbb"),
    }
    (feed,) = build_feeds(rows, results, {})
    assert feed.state == UP

    del results["https://a.org/TripUpdate.pb"]
    results["https://a.org/TripUpdate.pb"] = failed("https://a.org/TripUpdate.pb")
    (feed,) = build_feeds(rows, results, {})
    assert feed.state == PARTIAL


def test_ids_are_minted_deterministically_and_reused_by_overlap():
    groups = [["a", "b"], ["c"]]
    first = assign_ids(groups, {})
    assert first == assign_ids(groups, {})
    assert all(feed_id.startswith("f-") for feed_id in first)

    existing = {first[0]: {"a", "b"}, first[1]: {"c"}}
    # "c" joins a, b: the bigger overlap keeps its id, "c"'s id is left free.
    assert assign_ids([["a", "b", "c"]], existing) == [first[0]]


def test_a_split_feed_keeps_its_id_on_the_larger_part():
    existing = {"f-old": {"a", "b", "c"}}
    result = assign_ids([["a"], ["b", "c"]], existing)
    assert result[1] == "f-old"
    assert result[0] != "f-old"


def _history(rows, results):
    record(rows, fold(rows, results), results, NOW)


def test_a_feed_id_survives_a_member_being_added(session_factory):
    rt = [
        row("md:mdb-1:rt", vehicles="https://rt.example.org/x/vehicles"),
        row("md:mdb-2:rt", trip_updates="https://rt.example.org/x/trips"),
    ]
    _history(rt, {})
    (before,) = build_feeds(rt, {}, load_existing())
    persist([before])

    grown = [*rt, row("md:mdb-3:rt", alerts="https://rt.example.org/x/alerts")]
    _history(grown, {})
    (after,) = build_feeds(grown, {}, load_existing())
    persist([after])

    assert after.feed_id == before.feed_id
    with session_factory() as session:
        members = session.scalars(select(FeedMember.source_id)).all()
        assert sorted(members) == ["md:mdb-1:rt", "md:mdb-2:rt", "md:mdb-3:rt"]


def test_a_feed_that_loses_its_group_is_kept_absent_and_returns(session_factory):
    a = [row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip")]
    b = [row("tl:f-b:static", kind="static", scheduled="https://b.org/g.zip")]

    _history(a + b, {})
    first = build_feeds(a + b, {}, load_existing())
    persist(first)
    a_id = next(f.feed_id for f in first if f.members == ("tl:f-a:static",))

    _history(b, {})
    persist(build_feeds(b, {}, load_existing()))
    with session_factory() as session:
        assert session.get(FeedRecord, a_id).present is False

    _history(a + b, {})
    again = build_feeds(a + b, {}, load_existing())
    persist(again)
    assert a_id in {f.feed_id for f in again}
    with session_factory() as session:
        assert session.get(FeedRecord, a_id).present is True


def test_moved_to_names_the_feed_holding_most_members():
    a = row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip")
    (feed,) = build_feeds([a], {}, {"f-new": {"tl:f-a:static"}})
    members = {"f-old": {"tl:f-a:static", "md:gone:static"}, "f-new": set()}
    assert moved_to(members, [feed]) == {"f-old": "f-new"}
    assert moved_to({"f-lost": {"md:gone:static"}}, [feed]) == {}


def test_a_feed_merged_into_another_is_moved_to_it(session_factory):
    a = [row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip")]
    b = [row("md:mdb-1:static", kind="static", scheduled="https://b.org/g.zip")]
    _history(a + b, {})
    first = build_feeds(a + b, {}, load_existing())
    persist(first)
    ids = {f.members[0]: f.feed_id for f in first}

    # b's row now also lists a's URL, so the two are one feed.
    joined = [*a, replace(b[0], urls={"scheduled": "http://a.org/g.zip"})]
    _history(joined, {})
    (merged,) = build_feeds(joined, {}, load_existing())
    persist([merged])
    loser = ({*ids.values()} - {merged.feed_id}).pop()
    assert load_moved() == {loser: merged.feed_id}


def test_a_feed_named_for_its_operator_keeps_the_providers_subtitle():
    tl = replace(
        row("tl:f-a:static", kind="static", scheduled="https://a.org/g.zip"),
        name="MTA",
        operator_name="MTA",
    )
    md = replace(
        row("md:mdb-1:static", kind="static", scheduled="https://a.org/g.zip"),
        name="Metropolitan Transit Authority (Brooklyn Bus)",
        operator_name="Metropolitan Transit Authority",
    )
    (feed,) = build_feeds([tl, md], {}, {})
    assert (feed.name, feed.subtitle) == ("MTA", "Brooklyn Bus")


def test_feeds_sharing_a_name_get_fallback_subtitles():
    def operated(feed_id: str, url: str) -> Source:
        return replace(
            row(f"tl:{feed_id}:static", kind="static", scheduled=url),
            name="MTA",
            operator_name="MTA",
        )

    brooklyn = operated("f-dr5r-mtanyctbusbrooklyn", "https://s3.example.org/b.zip")
    bronx = operated("f-dr72-mtanyctbusbronx", "https://s3.example.org/bx.zip")
    other = replace(
        row("md:mdb-9:static", kind="static", scheduled="https://o.org/g.zip"),
        name="Other",
        operator_name="Other",
    )
    feeds = {
        f.urls["scheduled"][0]: f for f in build_feeds([brooklyn, bronx, other], {}, {})
    }
    assert feeds["https://s3.example.org/b.zip"].subtitle == "mtanyctbusbrooklyn"
    assert feeds["https://s3.example.org/bx.zip"].subtitle == "mtanyctbusbronx"
    assert feeds["https://o.org/g.zip"].subtitle == ""


def test_a_fallback_subtitle_prefers_the_schedules_agency_then_the_file_name():
    a = replace(
        row("md:mdb-1:static", kind="static", scheduled="https://a.org/east.zip"),
        name="Metro",
        operator_name="Metro",
    )
    b = replace(
        row("md:mdb-2:static", kind="static", scheduled="https://a.org/west.zip"),
        name="Metro",
        operator_name="Metro",
    )
    contents = {
        "https://a.org/east.zip": content(
            "https://a.org/east.zip", agencies=[{"name": "Metro East"}]
        ),
        "https://a.org/west.zip": content(
            "https://a.org/west.zip", agencies=[{"name": "Metro"}]
        ),
    }
    feeds = {f.urls["scheduled"][0]: f for f in build_feeds([a, b], {}, {}, contents)}
    assert feeds["https://a.org/east.zip"].subtitle == "Metro East"
    assert feeds["https://a.org/west.zip"].subtitle == "west"


TRIPS = {"trips": 3}


def test_same_cleaned_data_at_different_bytes_is_one_feed():
    rows = [
        row("tl:f-a:static", kind="static", scheduled="https://s3.example.org/a.zip"),
        row("md:mdb-1:static", kind="static", scheduled="http://a.org/g.zip"),
    ]
    same = {
        "https://s3.example.org/a.zip": content(
            "https://s3.example.org/a.zip", "aa", cleanedHash="c1", counts=TRIPS
        ),
        "http://a.org/g.zip": content(
            "http://a.org/g.zip", "bb", cleanedHash="c1", counts=TRIPS
        ),
    }
    assert len(group(rows, same)) == 1

    # Schedules without trips never join on the hash.
    empty = {
        url: replace(found, facts={**found.facts, "counts": {"trips": 0}})
        for url, found in same.items()
    }
    assert len(group(rows, empty)) == 2
    assert len(group(rows, same, clean=False)) == 2

    unreadable = {
        url: replace(found, outcome="missing_files") for url, found in same.items()
    }
    assert len(group(rows, unreadable)) == 2
    different = dict(
        same, **{"http://a.org/g.zip": content("http://a.org/g.zip", "bb")}
    )
    assert len(group(rows, different)) == 2


def agencies(*names: str) -> list[dict]:
    return [{"name": name} for name in names]


def located(url: str, bbox: list[float], *names: str) -> FeedContent:
    return content(url, agencies=agencies(*names), location={"bbox": bbox})


def test_normalize_agency_drops_accents_case_and_punctuation():
    assert normalize_agency("  Münchner Verkehrs-Gesellschaft (MVG) ") == (
        "munchner verkehrs gesellschaft mvg"
    )


def test_agencies_and_bbox_come_from_every_scheduled_url():
    two = [
        row("tl:f-a:static", kind="static", scheduled="https://a.org/1.zip"),
        replace(
            row("tl:f-a:static2", kind="static", scheduled="https://a.org/2.zip"),
            feed_id="f-a",
        ),
    ]
    contents = {
        "https://a.org/1.zip": located("https://a.org/1.zip", [0, 0, 1, 1], "A", "B"),
        "https://a.org/2.zip": located("https://a.org/2.zip", [2, 2, 3, 3], "b", "C"),
    }
    (feed,) = build_feeds(two, {}, {}, contents)
    assert feed.agencies == ("A", "B", "C")
    assert feed.bbox == (0, 0, 3, 3)


def test_an_aggregate_contains_the_feeds_whose_agencies_it_has():
    rows = [
        row("md:mdb-1:static", kind="static", scheduled="https://agg.org/all.zip"),
        row("md:mdb-2:static", kind="static", scheduled="https://city.org/g.zip"),
        row("md:mdb-3:static", kind="static", scheduled="https://nb.org/g.zip"),
        row("md:mdb-4:static", kind="static", scheduled="https://far.org/g.zip"),
    ]
    contents = {
        "https://agg.org/all.zip": located(
            "https://agg.org/all.zip", [0, 0, 10, 10], "City Bus", "Rail Co"
        ),
        "https://city.org/g.zip": located(
            "https://city.org/g.zip", [1, 1, 2, 2], "city bus"
        ),
        "https://nb.org/g.zip": located(
            "https://nb.org/g.zip", [3, 3, 4, 4], "Rail Co", "Ferry"
        ),
        # Same name, far away: no overlap.
        "https://far.org/g.zip": located(
            "https://far.org/g.zip", [50, 50, 51, 51], "City Bus"
        ),
    }
    feeds = build_feeds(rows, {}, {}, contents)
    by_url = {feed.urls["scheduled"][0]: feed for feed in feeds}
    agg = by_url["https://agg.org/all.zip"]
    city = by_url["https://city.org/g.zip"]
    nb = by_url["https://nb.org/g.zip"]
    far = by_url["https://far.org/g.zip"]

    assert set(agg.overlaps) == {
        Overlap(city.feed_id, CONTAINS, ("City Bus",), (None,), (None,)),
        Overlap(nb.feed_id, SHARES, ("Rail Co",), (None,), (None,)),
    }
    assert city.overlaps == (
        Overlap(agg.feed_id, CONTAINED_IN, ("city bus",), (None,), (None,)),
    )
    assert nb.overlaps == (
        Overlap(agg.feed_id, SHARES, ("Rail Co",), (None,), (None,)),
    )
    assert far.overlaps == ()


def printed(
    **agencies: list[tuple[tuple[int, int], tuple[int, int]]],
) -> FeedFingerprint:
    """A fingerprint with each agency's edges between (row, column) cells, and
    those cells."""

    def at(row: int, column: int) -> int:
        return row << 32 | column

    return FeedFingerprint(
        agencies=tuple(
            AgencyFingerprint(
                agency_id=name,
                name=name,
                cells=frozenset(at(*cell) for edge in edges for cell in edge),
                edges=frozenset(at(*a) << 64 | at(*b) for a, b in edges),
            )
            for name, edges in agencies.items()
        ),
        reappearances=0,
    )


LINE = [((10, i), (10, i + 1)) for i in range(0, 200, 2)]


def scored_feeds(prints: dict[str, FeedFingerprint]) -> dict[str, Feed]:
    """The aggregate test's feeds, with the agg, city and nb zips fingerprinted
    by `prints` (by sha256)."""
    rows = [
        row("md:mdb-1:static", kind="static", scheduled="https://agg.org/all.zip"),
        row("md:mdb-2:static", kind="static", scheduled="https://city.org/g.zip"),
        row("md:mdb-3:static", kind="static", scheduled="https://nb.org/g.zip"),
    ]
    facts = {
        "agg": ([0, 0, 10, 10], ("City_Bus", "Rail_Co")),
        "city": ([1, 1, 2, 2], ("City_Bus",)),
        "nb": ([3, 3, 4, 4], ("Rail_Co", "Ferry")),
    }
    contents = {
        f"https://{host}.org/{'all' if host == 'agg' else 'g'}.zip": content(
            f"https://{host}.org/{'all' if host == 'agg' else 'g'}.zip",
            sha256=host,
            agencies=agencies(*names),
            location={"bbox": box},
        )
        for host, (box, names) in facts.items()
    }
    feeds = build_feeds(rows, {}, {}, contents, prints.get)
    return {feed.zips[0]: feed for feed in feeds}


def test_a_shared_agency_whose_edges_do_not_match_is_dropped():
    # City_Bus runs the same line in agg and city; Rail_Co shares no edge.
    elsewhere = [((50, i), (50, i + 1)) for i in range(0, 200, 2)]
    feeds = scored_feeds(
        {
            "agg": printed(City_Bus=LINE, Rail_Co=LINE[:10]),
            "city": printed(City_Bus=LINE[:50]),
            "nb": printed(Rail_Co=elsewhere, Ferry=elsewhere),
        }
    )
    agg, city, nb = feeds["agg"], feeds["city"], feeds["nb"]
    # agg's cell 100 is next to city's last cell, 99.
    whole, part = Side(100, 50, 200, 101), Side(50, 50, 100, 100)
    assert agg.overlaps == (
        Overlap(city.feed_id, CONTAINS, ("City_Bus",), (1.0,), ((whole, part),)),
    )
    assert city.overlaps == (
        Overlap(agg.feed_id, CONTAINED_IN, ("City_Bus",), (1.0,), ((part, whole),)),
    )
    assert nb.overlaps == ()


def test_containment_is_of_the_side_with_fewer_edges_within_one_cell():
    # nb's Rail_Co is one row off agg's on 30 of its 40 edges, far off on 10.
    near = [((11, c), (11, d)) for (_, c), (_, d) in LINE[:30]]
    far = [((80, c), (80, d)) for (_, c), (_, d) in LINE[:10]]
    feeds = scored_feeds(
        {
            "agg": printed(City_Bus=LINE, Rail_Co=LINE),
            "city": printed(City_Bus=LINE),
            "nb": printed(Rail_Co=near + far, Ferry=far),
        }
    )
    (overlap,) = feeds["nb"].overlaps
    assert overlap.kind == SHARES
    assert overlap.scores == (0.75,)
    # agg's first 30 edges are one row off nb's, and its cells 0 to 60 are
    # next to nb's cells 0 to 59.
    assert overlap.counts == ((Side(40, 30, 80, 60), Side(100, 30, 200, 61)),)


def test_a_feed_without_a_fingerprint_keeps_the_name_match():
    feeds = scored_feeds({"agg": printed(City_Bus=LINE, Rail_Co=LINE)})
    assert feeds["city"].overlaps == (
        Overlap(feeds["agg"].feed_id, CONTAINED_IN, ("City_Bus",), (None,), (None,)),
    )


def test_a_multi_agency_feed_keeps_its_catalog_name():
    md = replace(
        row("md:mdb-784:static", kind="static", scheduled="https://a.org/de.zip"),
        name="Rursee-Schifffahrt KG",
        operator_name="Rursee-Schifffahrt KG",
    )
    facts = {
        "agencies": agencies("Rursee-Schifffahrt KG", "MVG", "VRR"),
        "feedInfo": {"publisher": "DELFI e.V."},
    }
    contents = {"https://a.org/de.zip": content("https://a.org/de.zip", **facts)}
    feed = build_feeds([md], {}, {}, contents)[0]
    assert feed.name == "Rursee-Schifffahrt KG"
    assert len(feed.agencies) == 3
