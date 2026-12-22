"""License metadata: what each catalog states, per row, per feed and counted."""

import json
from datetime import UTC, datetime

import pytest

from gtfs_zone_feed_catalog import artifacts
from gtfs_zone_feed_catalog.assets import (
    mobility_database,
    ntd,
    transitland_atlas,
    transitous,
)
from gtfs_zone_feed_catalog.assets.feeds import build_feeds
from gtfs_zone_feed_catalog.catalog import Source
from gtfs_zone_feed_catalog.licenses import FLAGS, camel

NOW = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
URL = "https://example.org/gtfs.zip"


def atlas(license_: object = None, feed_id: str = "f-a", **urls: str) -> list[Source]:
    feed = {"id": feed_id, "urls": urls or {"static_current": URL}}
    if license_ is not None:
        feed["license"] = license_
    return transitland_atlas.build_sources([("example.org", {"feeds": [feed]})])


def mdb(feed_id: str = "mdb-1", **source_info: object) -> list[Source]:
    return mobility_database.build_static_sources(
        [{"id": feed_id, "source_info": {"producer_url": URL, **source_info}}]
    )


def transitous_rows(license_: object) -> list[Source]:
    source = {"name": "A", "type": "http", "url": URL, "license": license_}
    return transitous.build_sources({"fr": [source]})


def ntd_rows() -> list[Source]:
    return ntd.build_sources([{"ntd_id": "1", "weblink": {"url": URL}}])


def feed_of(*rows: Source) -> dict:
    (feed,) = build_feeds(list(rows), {})
    (entry,) = json.loads(artifacts.feeds_document([feed], {}, NOW, sources=rows))[
        "feeds"
    ]
    return entry


def test_an_atlas_license_is_read_whole():
    license_ = {
        "spdx_identifier": "CC-BY-4.0",
        "url": "https://example.org/terms",
        "use_without_attribution": "no",
        "create_derived_product": "yes",
        "redistribution_allowed": "yes",
        "commercial_use_allowed": "unknown",
        "share_alike_optional": "yes",
        "attribution_text": "Data by A",
        "attribution_instructions": "Link to A",
    }
    (row,) = atlas(license_)
    assert artifacts.source_row(row, None)["license"] == {
        "spdx_id": "CC-BY-4.0",
        **{key: value for key, value in license_.items() if key != "spdx_identifier"},
    }
    entry = feed_of(row)
    assert entry["license"] == {
        "spdxIds": ["CC-BY-4.0"],
        "useWithoutAttribution": "no",
        "createDerivedProduct": "yes",
        "redistributionAllowed": "yes",
        "commercialUseAllowed": "unknown",
        "shareAlikeOptional": "yes",
        "attributionTexts": ["Data by A"],
        "attributionInstructions": ["Link to A"],
    }
    assert entry["licenses"] == ["https://example.org/terms"]


def test_an_spdx_id_alone_is_a_license_and_states_no_flag():
    (row,) = atlas({"spdx_identifier": "CC0-1.0"})
    published = artifacts.source_row(row, None)
    assert published["license"] == {"spdx_id": "CC0-1.0"}
    assert "license_url" not in published
    entry = feed_of(row)
    assert entry["license"] == {"spdxIds": ["CC0-1.0"]}
    assert "licenses" not in entry


@pytest.mark.parametrize("flag", FLAGS)
@pytest.mark.parametrize("value", ["yes", "no", "unknown"])
def test_each_flag_value_reaches_the_row_and_the_feed(flag: str, value: str):
    (row,) = atlas({flag: value})
    assert artifacts.source_row(row, None)["license"] == {flag: value}
    assert feed_of(row)["license"] == {camel(flag): value}


@pytest.mark.parametrize(
    ("given", "read"), [("No", "no"), (False, "unknown"), ("maybe", "unknown")]
)
def test_a_flag_outside_the_schema_never_reads_as_yes(given: object, read: str):
    (row,) = atlas({"redistribution_allowed": given})
    license_ = artifacts.source_row(row, None)["license"]
    assert license_ == {"redistribution_allowed": read}


@pytest.mark.parametrize("license_", [None, {}, {"url": ""}, "CC0-1.0"])
def test_a_missing_license_adds_no_field(license_: object):
    if isinstance(license_, str):
        (row,) = transitous_rows(license_)
    else:
        (row,) = atlas(license_)
    assert "license" not in artifacts.source_row(row, None)
    assert not {"license", "licenses"} & set(feed_of(row))


def test_a_mobility_database_license_keeps_its_fields_and_infers_no_flag():
    tags = ["family:CC", "notes:attribution-required", "notes:no-derivatives"]
    (row,) = mdb(
        license_url="https://example.org/terms",
        license_id="CC-BY-ND-2.0",
        license_is_spdx=True,
        license_tags=tags,
        license_notes="Normalized",
    )
    assert artifacts.source_row(row, None)["license"] == {
        "spdx_id": "CC-BY-ND-2.0",
        "url": "https://example.org/terms",
        "tags": tags,
        "notes": "Normalized",
    }
    assert feed_of(row)["license"] == {"spdxIds": ["CC-BY-ND-2.0"]}


def test_a_mobility_database_id_that_is_not_spdx_is_not_published_as_one():
    (row,) = mdb(license_id="custom-1", license_is_spdx=False)
    assert artifacts.source_row(row, None)["license"] == {"id": "custom-1"}
    assert "license" not in feed_of(row)


@pytest.mark.parametrize("key", ["attribution-text", "attribution_text"])
def test_a_transitous_license_keeps_its_fields(key: str):
    (row,) = transitous_rows(
        {
            "spdx-identifier": "ODbL-1.0",
            "url": None,
            key: "Data by A",
            "publisher": "A",
            "publisher-url": "https://a.org",
        }
    )
    published = artifacts.source_row(row, None)
    # The URL is the SPDX page, which Transitous does not state.
    assert published["license_url"] == "https://spdx.org/licenses/ODbL-1.0.html"
    assert published["license"] == {
        "spdx_id": "ODbL-1.0",
        "attribution_text": "Data by A",
        "publisher": "A",
        "publisher_url": "https://a.org",
    }


def test_an_ntd_row_states_no_license():
    (row,) = ntd_rows()
    assert "license" not in artifacts.source_row(row, None)


def test_one_no_makes_the_feed_no_and_a_yes_outranks_unknown():
    unknown, yes, no = (
        atlas(
            {"redistribution_allowed": value, "commercial_use_allowed": other},
            f"f-{value}",
        )[0]
        for value, other in (("unknown", "unknown"), ("yes", "yes"), ("no", "yes"))
    )
    assert feed_of(unknown, yes)["license"]["redistributionAllowed"] == "yes"
    entry = feed_of(unknown, yes, no, *mdb(license_id="CC0-1.0", license_is_spdx=True))
    assert entry["license"] == {
        "redistributionAllowed": "no",
        "commercialUseAllowed": "yes",
        "spdxIds": ["CC0-1.0"],
    }


def test_a_schedule_and_its_realtime_keep_their_own_license():
    static = mdb(license_id="CC0-1.0", license_is_spdx=True)
    realtime = atlas(
        {"redistribution_allowed": "no"},
        static_current=URL,
        realtime_alerts="https://example.org/alerts",
    )
    entry = feed_of(*static, *(row for row in realtime if row.kind == "rt"), *atlas())
    assert entry["license"] == {"spdxIds": ["CC0-1.0"]}
    assert entry["realtimeLicense"] == {"redistributionAllowed": "no"}


def test_an_atlas_license_covers_both_kinds_the_entry_lists():
    entry = feed_of(
        *atlas(
            {"redistribution_allowed": "no"},
            static_current=URL,
            realtime_alerts="https://example.org/alerts",
        )
    )
    assert entry["license"] == {"redistributionAllowed": "no"}
    assert entry["realtimeLicense"] == {"redistributionAllowed": "no"}


def test_a_license_stated_only_as_a_url_is_in_licenses():
    entry = feed_of(*atlas({"url": "https://example.org/terms"}))
    assert entry["licenses"] == ["https://example.org/terms"]
    assert "license" not in entry


def test_source_stats_count_each_value_per_catalog_entry_and_per_feed():
    rows = [
        *atlas(
            {"redistribution_allowed": "no", "attribution_text": "A"},
            static_current=URL,
            realtime_alerts="https://example.org/alerts",
        ),
        *atlas({"redistribution_allowed": "yes"}, "f-b"),
        *atlas(None, "f-c", static_current="https://c.org/gtfs.zip"),
        *mdb(license_id="CC0-1.0", license_is_spdx=True),
        *ntd_rows(),
    ]
    doc = json.loads(artifacts.source_stats_document(rows, build_feeds(rows, {}), NOW))
    atlas_stats = doc["catalogs"]["transitland"]["license"]
    assert atlas_stats["stated"] == 2
    assert atlas_stats["redistributionAllowed"] == {"no": 1, "yes": 1, "unstated": 1}
    assert atlas_stats["commercialUseAllowed"] == {"unstated": 3}
    assert atlas_stats["attributionTexts"] == 1
    assert doc["catalogs"]["mobilitydatabase"]["license"]["spdxIds"] == {"CC0-1.0": 1}
    assert doc["catalogs"]["ntd"]["license"]["stated"] == 0
    assert doc["license"]["stated"] == 1
    assert doc["license"]["redistributionAllowed"] == {"no": 1, "unstated": 1}
    assert doc["license"]["spdxIds"] == {"CC0-1.0": 1}
