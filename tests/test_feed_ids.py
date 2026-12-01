"""Feed ids: anchors, carried identities and held absent rows."""

import hashlib
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select

from gtfs_zone_feed_catalog.assets import check_history
from gtfs_zone_feed_catalog.assets.check_history import fold, record
from gtfs_zone_feed_catalog.assets.feeds import (
    Feed,
    build_feeds,
    load_history,
    load_moved,
    persist,
)
from gtfs_zone_feed_catalog.assets.history_retention import prune
from gtfs_zone_feed_catalog.catalog import Source
from gtfs_zone_feed_catalog.feed_ids import (
    IdHistory,
    apply,
    assign_ids,
    carry,
    mint,
)
from gtfs_zone_feed_catalog.history.models import FeedMember, FeedRecord, SourceRecord
from gtfs_zone_feed_catalog.settings import settings

DAY = timedelta(days=1)
START = datetime(2026, 9, 1, tzinfo=UTC)


class Clock(datetime):
    """`datetime` whose now() is the run being simulated."""

    at = START

    @classmethod
    def now(cls, tz=None):
        return cls.at


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    monkeypatch.setattr(check_history, "datetime", Clock)


def hashed(source_id: str) -> str:
    return f"f-{hashlib.sha256(source_id.encode()).hexdigest()[:10]}"


def static(source_id: str, url: str, **fields) -> Source:
    catalog, feed_id, _ = source_id.split(":")
    return Source(
        source_id=source_id,
        catalog={"tl": "transitland", "md": "mobilitydatabase", "ntd": "ntd"}[catalog],
        kind="static",
        feed_id=feed_id,
        name=source_id,
        urls={"scheduled": url},
        **fields,
    )


def run(rows: list[Source], now: datetime) -> list[Feed]:
    """One daily run: source history, then feeds, as the assets do."""
    Clock.at = now
    record(rows, fold(rows, {}), {}, now)
    history = load_history()
    change = carry(rows, history)
    feeds = build_feeds(rows, {}, apply(history, change))
    persist(feeds, now, change)
    return feeds


def by_member(feeds: list[Feed]) -> dict[str, str]:
    return {m: f.feed_id for f in feeds for m in f.members}


def test_the_id_hashes_the_member_first_seen_earliest():
    history = IdHistory(
        first_seen={"tl:f-a:static": START, "md:mdb-1:static": START + DAY}
    )
    assert assign_ids([["md:mdb-1:static", "tl:f-a:static"]], history) == [
        hashed("tl:f-a:static")
    ]
    # Same day: the smaller row id.
    tied = IdHistory(first_seen={"tl:f-a:static": START, "md:mdb-1:static": START})
    assert assign_ids([["md:mdb-1:static", "tl:f-a:static"]], tied) == [
        hashed("md:mdb-1:static")
    ]
    assert assign_ids([["tl:f-a:static"], ["md:mdb-1:static"]]) == [
        hashed("tl:f-a:static"),
        hashed("md:mdb-1:static"),
    ]


def test_a_join_then_a_split_leaves_every_id_where_it_was():
    history = IdHistory(first_seen={"a": START, "b": START + DAY, "c": START + 2 * DAY})
    apart = assign_ids([["a"], ["b", "c"]], history)
    joined = assign_ids([["a", "b", "c"]], history)
    assert joined == [apart[0]]
    assert assign_ids([["a"], ["b", "c"]], history) == apart


def test_a_hash_clash_mints_a_suffixed_id():
    taken = {mint("x", set())}
    assert mint("x", taken) not in taken
    assert mint("x", taken).startswith("f-")


def test_an_absent_anchor_keeps_the_id_and_returns_to_it(session_factory):
    old = static("tl:f-a:static", "https://a.org/g.zip")
    new = static("md:mdb-1:static", "https://a.org/g.zip")
    (first,) = run([old], START)
    (joined,) = run([old, new], START + DAY)
    assert joined.feed_id == first.feed_id == hashed(old.source_id)

    (alone,) = run([new], START + 2 * DAY)
    assert alone.feed_id == first.feed_id
    assert alone.held == (old.source_id,)

    (back,) = run([old, new], START + 3 * DAY)
    assert back.feed_id == first.feed_id
    assert back.held == ()


def test_an_anchor_past_retention_hands_the_id_on(session_factory, monkeypatch):
    monkeypatch.setattr(settings, "source_absent_retention_days", 30)
    old = static("tl:f-a:static", "https://a.org/g.zip")
    new = static("md:mdb-1:static", "https://a.org/g.zip")
    run([old], START)
    run([old, new], START + DAY)
    (alone,) = run([new], START + 2 * DAY)
    assert alone.feed_id == hashed(old.source_id)
    prune(START + 40 * DAY)
    (after,) = run([new], START + 40 * DAY)
    assert after.feed_id == hashed(new.source_id)
    assert load_moved() == {alone.feed_id: after.feed_id}


def test_a_transitland_rename_keeps_the_id(session_factory):
    old = static("tl:f-徳島市~bus:static", "https://a.org/g.zip")
    (first,) = run([old], START)
    new = static(
        "tl:f-tokushimacity~bus:static",
        "https://a.org/new.zip",
        supersedes_ids=("f-徳島市~bus",),
    )
    (renamed,) = run([new], START + DAY)
    assert renamed.feed_id == first.feed_id


def test_an_ntd_url_change_keeps_the_id(session_factory):
    old = static("ntd:10005-aaaaaa:static", "https://trillium.example/lowell.zip")
    new = static("ntd:10005-bbbbbb:static", "https://lowell.example/gtfs.zip")
    other = static("ntd:20001-cccccc:static", "https://other.example/gtfs.zip")
    (first, _) = sorted(run([old, other], START), key=lambda f: f.members)
    # NTD republishes weeks later with the new URL.
    feeds = run([new, other], START + 30 * DAY)
    assert by_member(feeds)[new.source_id] == first.feed_id


def test_an_ntd_agency_swapping_one_of_two_urls_does_not_carry(session_factory):
    a = static("ntd:10005-aaaaaa:static", "https://a.example/gtfs.zip")
    b = static("ntd:10005-bbbbbb:static", "https://b.example/gtfs.zip")
    c = static("ntd:10005-cccccc:static", "https://c.example/gtfs.zip")
    run([a, b], START)
    feeds = run([b, c], START + DAY)
    assert by_member(feeds)[c.source_id] == hashed(c.source_id)


def test_an_mdb_redirect_carries_only_once_the_old_row_is_gone(session_factory):
    old = static("md:mdb-1:static", "https://a.org/old.zip", redirects=("mdb-2",))
    new = static("md:mdb-2:static", "https://a.org/new.zip")
    feeds = run([old, new], START)
    assert by_member(feeds) == {
        old.source_id: hashed(old.source_id),
        new.source_id: hashed(new.source_id),
    }

    (carried,) = run([new], START + DAY)
    assert carried.feed_id == hashed(old.source_id)
    assert load_moved() == {hashed(new.source_id): carried.feed_id}


def test_a_carried_identity_outlives_its_row(session_factory, monkeypatch):
    monkeypatch.setattr(settings, "source_absent_retention_days", 30)
    old = static("tl:f-old:static", "https://a.org/g.zip")
    new = static("tl:f-new:static", "https://b.org/g.zip", supersedes_ids=("f-old",))
    (first,) = run([old], START)
    run([new], START + DAY)
    prune(START + 40 * DAY)
    (later,) = run([new], START + 40 * DAY)
    assert later.feed_id == first.feed_id
    with session_factory() as session:
        assert session.get(SourceRecord, old.source_id) is None
        source = session.get(SourceRecord, new.source_id)
        assert source.predecessor == old.source_id
        assert source.first_seen.replace(tzinfo=UTC) == START


def test_a_returning_predecessor_takes_its_identity_back(session_factory):
    old = static("tl:f-old:static", "https://a.org/g.zip")
    new = static("tl:f-new:static", "https://b.org/g.zip", supersedes_ids=("f-old",))
    run([old], START)
    (carried,) = run([new], START + DAY)
    assert carried.feed_id == hashed(old.source_id)
    feeds = run([old, new], START + 2 * DAY)
    assert by_member(feeds) == {
        old.source_id: hashed(old.source_id),
        new.source_id: hashed(new.source_id),
    }


def test_legacy_ids_move_to_the_new_ones(session_factory):
    rows = [static("tl:f-a:static", "https://a.org/g.zip")]
    Clock.at = START
    record(rows, fold(rows, {}), {}, START)
    (legacy,) = build_feeds(rows, {}, None)
    persist([replace(legacy, feed_id="f-legacy0000")], START)

    (feed,) = run(rows, START + DAY)
    assert feed.feed_id == hashed("tl:f-a:static")
    assert load_moved() == {"f-legacy0000": feed.feed_id}
    with session_factory() as session:
        assert session.get(FeedRecord, "f-legacy0000").present is False
        assert session.scalars(select(FeedMember.feed_id)).all() == [feed.feed_id]
