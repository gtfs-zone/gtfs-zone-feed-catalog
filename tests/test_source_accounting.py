import json
from datetime import UTC, datetime

from gtfs_zone_feed_catalog import artifacts
from gtfs_zone_feed_catalog.assets import mobility_database, ntd, transitland_atlas
from gtfs_zone_feed_catalog.assets import transitous as transitous_
from gtfs_zone_feed_catalog.assets.source_accounting import account
from gtfs_zone_feed_catalog.catalog import Listing, Tally


def balanced(tally: Tally) -> bool:
    return tally.read == tally.kept + sum(tally.excluded.values())


def test_transitland_accounts_for_every_feed():
    docs = [
        (
            "a.dmfr.json",
            {
                "feeds": [
                    {"id": "f-ok", "urls": {"static_current": "https://a.org/g.zip"}},
                    {
                        "id": "f-both",
                        "urls": {
                            "static_current": "https://b.org/g.zip",
                            "realtime_alerts": "https://b.org/alerts",
                        },
                    },
                    {"id": "f-old", "urls": {"static_historic": ["https://c.org/"]}},
                    {"id": "f-rt", "spec": "gtfs-rt", "urls": {}},
                    {"id": "f-bike", "spec": "gbfs", "urls": {}},
                    {"urls": {"static_current": "https://d.org/g.zip"}},
                ]
            },
        ),
        (
            "b.dmfr.json",
            {
                "feeds": [
                    {"id": "f-ok", "urls": {"static_current": "https://a.org/g.zip"}}
                ]
            },
        ),
    ]
    tally = Tally()
    rows = transitland_atlas.build_sources(docs, tally)
    assert len(rows) == 4
    assert (tally.read, tally.kept) == (7, 3)
    old = next(row for row in rows if row.feed_id == "f-old")
    assert (old.source_id, old.urls) == ("tl:f-old:static", {})
    assert tally.excluded == {
        "noUrl": 1,
        "spec:gbfs": 1,
        "noId": 1,
        "repeated": 1,
    }
    assert balanced(tally)


def test_mobility_database_accounts_for_every_feed():
    feeds = [
        {"id": "mdb-1", "source_info": {"producer_url": "https://a.org/g.zip"}},
        {"id": "mdb-2", "source_info": {}},
        {"source_info": {"producer_url": "https://b.org/g.zip"}},
    ]
    tally = Tally()
    mobility_database.build_static_sources(feeds, tally)
    mobility_database.build_realtime_sources(
        [{"id": "mdb-3", "source_info": {"producer_url": "https://a.org/rt"}}], tally
    )
    assert (tally.read, tally.kept) == (4, 2)
    assert tally.excluded == {"noUrl": 1, "noId": 1}
    assert balanced(tally)


def test_ntd_accounts_for_every_record_and_keeps_a_non_http_weblink():
    records = [
        {"ntd_id": "1", "weblink": {"url": "https://a.org/g.zip"}},
        {"ntd_id": "1", "weblink": {"url": "https://a.org/g.zip"}},
        {"ntd_id": "2", "weblink": None},
        {"ntd_id": "", "weblink": {"url": "https://b.org/g.zip"}},
        {"ntd_id": "3", "weblink": {"url": "ftp://c.org/g.zip"}},
    ]
    tally = Tally()
    rows = ntd.build_sources(records, tally)
    assert sorted(row.urls["scheduled"] for row in rows) == [
        "ftp://c.org/g.zip",
        "https://a.org/g.zip",
    ]
    assert (tally.read, tally.kept) == (5, 2)
    assert tally.excluded == {"repeated": 1, "noUrl": 1, "noId": 1}
    assert balanced(tally)


def test_transitous_accounts_for_every_source():
    regions = {
        "de": [
            {"name": "A", "type": "http", "url": "https://a.org/g.zip"},
            {"name": "B", "type": "http", "spec": "gbfs", "url": "https://b.org/"},
            {"name": "", "type": "http", "url": "https://c.org/g.zip"},
            {"name": "D", "type": "mobility-database"},
            {"name": "E", "type": "url"},
        ]
    }
    tally = Tally()
    transitous_.build_sources(regions, tally)
    assert (tally.read, tally.kept) == (5, 1)
    assert tally.excluded == {
        "spec:gbfs": 1,
        "noName": 1,
        "noReferenceId": 1,
        "noUrl": 1,
    }
    assert balanced(tally)


def test_a_dangling_reference_moves_from_kept_to_excluded():
    regions = {
        "de": [
            {"name": "A", "type": "http", "url": "https://a.org/g.zip"},
            {"name": "Bike", "type": "mobility-database", "mdb-id": "gbfs-x"},
        ]
    }
    tally = Tally()
    rows = transitous_.build_sources(regions, tally)
    counts = account({"transitous": Listing(rows, tally), "ntd": Listing()})
    assert counts["transitous"].read == 2
    assert counts["transitous"].kept == 1
    assert counts["transitous"].excluded == {"danglingReference": 1}
    assert counts["ntd"].read == 0


def test_source_stats_carries_the_accounting():
    tally = Tally()
    rows = ntd.build_sources(
        [
            {"ntd_id": "1", "weblink": {"url": "https://a.org/g.zip"}},
            {"ntd_id": "2", "weblink": None},
        ],
        tally,
    )
    body = artifacts.source_stats_document(
        rows,
        [],
        datetime(2026, 12, 5, tzinfo=UTC),
        accounting=account({"ntd": Listing(rows, tally)}),
    )
    stats = json.loads(body)["catalogs"]["ntd"]
    assert (stats["read"], stats["kept"], stats["excluded"]) == (2, 1, {"noUrl": 1})
