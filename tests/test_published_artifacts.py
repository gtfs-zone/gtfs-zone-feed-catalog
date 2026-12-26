"""Publishing to an in-memory store: what lands in the bucket, and what does not."""

import gzip
import json
from datetime import UTC, datetime, timedelta

import obstore
import pytest
from gtfs_zone_db_models.object_store import ObjectNotFound, ObjectStoreError

from gtfs_zone_feed_catalog import artifacts
from gtfs_zone_feed_catalog.assets.check_history import SourceStatus
from gtfs_zone_feed_catalog.assets.feeds import build_feeds
from gtfs_zone_feed_catalog.assets.published_artifacts import publish
from gtfs_zone_feed_catalog.catalog import Source

DAY_ONE = datetime(2026, 9, 20, 6, 0, tzinfo=UTC)

ROWS = [
    Source(
        source_id="tl:f-a:static",
        catalog="transitland",
        kind="static",
        feed_id="f-a",
        name="A",
        urls={"scheduled": "https://example.org/a.zip"},
    )
]
FEEDS = build_feeds(ROWS, {})
UP = {"tl:f-a:static": SourceStatus("tl:f-a:static", "up", status_code=200)}
DOWN = {"tl:f-a:static": SourceStatus("tl:f-a:static", "down", status_code=500)}


def test_a_first_run_writes_every_artifact(store):
    metadata = publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)

    assert metadata["snapshot_written"] == 1
    for key in (
        "sources.json",
        "feeds.json",
        "status.json",
        "search.json",
        "places.json",
        "summary.json",
        "source-stats.json",
    ):
        assert json.loads(store.get(key))
    assert json.loads(store.get("sources.json"))["sources"][0]["rowId"] == (
        "tl:f-a:static"
    )

    manifest = json.loads(store.get("manifest.json"))
    assert manifest["run_id"] == "run-1"
    assert json.loads(store.get("feeds.json"))["feeds"][0]["members"] == [
        "tl:f-a:static"
    ]
    assert set(manifest["artifacts"]) == {
        "sources.json",
        "feeds.json",
        "status.json",
        "search.json",
        "places.json",
        "summary.json",
        "source-stats.json",
        artifacts.SNAPSHOT_INDEX_KEY,
    }

    snapshot = json.loads(gzip.decompress(store.get("snapshots/2026-09-20.json.gz")))
    assert snapshot["sources"]["tl:f-a:static"]["state"] == "up"


def test_every_published_object_carries_the_cache_control(store):
    publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)

    keys = [meta["path"] for meta in obstore.list(store.store).collect()]
    assert "manifest.json" in keys
    for key in keys:
        attributes = obstore.get(store.store, key).attributes
        assert attributes["Cache-Control"] == artifacts.ARTIFACT_CACHE_CONTROL, key


def test_an_unchanged_day_writes_no_second_snapshot(store):
    publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)
    metadata = publish(store, ROWS, FEEDS, UP, "run-2", DAY_ONE + timedelta(days=1))

    assert metadata["snapshot_written"] == 0
    assert metadata["snapshots"] == 1
    with pytest.raises(ObjectNotFound):
        store.get("snapshots/2026-09-21.json.gz")
    # The daily artifacts are still refreshed; only the snapshot is skipped.
    assert json.loads(store.get("manifest.json"))["run_id"] == "run-2"


def test_a_changed_answer_writes_the_next_snapshot(store):
    publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)
    metadata = publish(store, ROWS, FEEDS, DOWN, "run-2", DAY_ONE + timedelta(days=1))

    assert metadata["snapshot_written"] == 1
    assert [
        e["date"]
        for e in json.loads(store.get(artifacts.SNAPSHOT_INDEX_KEY))["snapshots"]
    ] == ["2026-09-20", "2026-09-21"]


def test_snapshot_retention_deletes_the_objects_it_drops(store, monkeypatch):
    from gtfs_zone_feed_catalog.settings import settings

    # A one-day daily window and a one-day weekly window, so the second run's
    # retention pass has to thin the first run's snapshot away.
    monkeypatch.setattr(settings, "snapshot_daily_days", 1)
    monkeypatch.setattr(settings, "snapshot_weekly_days", 1)

    publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)
    publish(store, ROWS, FEEDS, DOWN, "run-2", DAY_ONE + timedelta(days=40))
    publish(
        store,
        ROWS,
        FEEDS,
        UP,
        "run-3",
        DAY_ONE + timedelta(days=80),
    )

    index = json.loads(store.get(artifacts.SNAPSHOT_INDEX_KEY))["snapshots"]
    kept = {entry["key"] for entry in index}
    assert (
        set(store.list_prefix(artifacts.SNAPSHOT_PREFIX))
        - {artifacts.SNAPSHOT_INDEX_KEY}
        == kept
    )


def test_the_index_lists_every_object_and_links_the_dataset(store):
    store.put("screenshots/editor/a b.png", b"png", content_type="image/png")
    publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)

    attributes = obstore.get(store.store, artifacts.INDEX_KEY).attributes
    assert attributes["Content-Type"] == artifacts.INDEX_CONTENT_TYPE
    page = store.get(artifacts.INDEX_KEY).decode()
    keys = [meta["path"] for meta in obstore.list(store.store).collect()]
    for key in keys:
        if key in (artifacts.INDEX_KEY, artifacts.DATASET_KEY):
            continue
        assert f">{key}</a>" in page, key
    assert 'href="manifest.json"' in page
    assert 'href="snapshots/2026-09-20.json.gz"' in page
    assert 'href="screenshots/editor/a%20b.png"' in page
    assert "<h2>screenshots/</h2>" in page
    assert ">index.html</a>" not in page
    assert page.count(f'<a href="{artifacts.DATASET_KEY}">') == 1
    assert "dataset.json</a> describes the feed catalog" in page
    assert f"{len(keys) - 2} files" in page


def test_the_dataset_describes_the_published_files(store):
    store.put("screenshots/editor/a.png", b"png", content_type="image/png")
    publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)

    document = json.loads(store.get(artifacts.DATASET_KEY))
    assert next(iter(document)) == "$schema"
    assert document["$schema"] == "https://gtfs.zone/data/dataset.schema.json"
    assert document["version"] == 1
    (dataset,) = document["datasets"]
    # No license or feed_url: neither is known, and unknown keys are omitted.
    assert set(dataset) == {
        "id",
        "modified",
        "index",
        "files",
        "attribution",
        "source",
    }
    assert dataset["id"] == "feed-catalog"
    assert dataset["modified"] == "2026-09-20T06:00:00Z"
    assert dataset["index"] == "https://data.gtfs.zone/manifest.json"
    assert dataset["source"] == ("https://github.com/gtfs-zone/gtfs-zone-feed-catalog")
    assert [f["path"] for f in dataset["files"]] == [
        "feeds.json",
        "manifest.json",
        "places.json",
        "search.json",
        "source-stats.json",
        "sources.json",
        "status.json",
        "summary.json",
    ]
    for file in dataset["files"]:
        body = store.get(file["path"])
        assert file == {
            "path": file["path"],
            "type": "application/json",
            "bytes": len(body),
            "sha256": artifacts.sha256(body),
        }
    assert [set(a) for a in dataset["attribution"]] == [{"name", "url"}] * 5

    attributes = obstore.get(store.store, artifacts.DATASET_KEY).attributes
    assert attributes["Content-Type"] == artifacts.ARTIFACT_CONTENT_TYPE


def test_the_dataset_is_written_last(store, monkeypatch):
    written = []
    put = store.put

    def recording_put(key, body, **kwargs):
        written.append(key)
        put(key, body, **kwargs)

    monkeypatch.setattr(store, "put", recording_put)
    publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)

    assert written[-1] == artifacts.DATASET_KEY
    assert written.count(artifacts.DATASET_KEY) == 1


def test_a_failed_dataset_write_fails_the_run_and_keeps_the_artifacts(
    store, monkeypatch
):
    put = store.put

    def failing_put(key, body, **kwargs):
        if key == artifacts.DATASET_KEY:
            raise ObjectStoreError("put failed")
        put(key, body, **kwargs)

    monkeypatch.setattr(store, "put", failing_put)
    with pytest.raises(ObjectStoreError):
        publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)

    manifest = json.loads(store.get(artifacts.MANIFEST_KEY))
    for key, entry in manifest["artifacts"].items():
        assert artifacts.sha256(store.get(key)) == entry["sha256"]


def test_the_index_escapes_object_names():
    obj = artifacts.BucketObject("<x>&.json", 3, DAY_ONE)
    page = artifacts.index_document([obj], DAY_ONE).decode()

    assert 'href="%3Cx%3E%26.json"' in page
    assert ">&lt;x&gt;&amp;.json</a>" in page
