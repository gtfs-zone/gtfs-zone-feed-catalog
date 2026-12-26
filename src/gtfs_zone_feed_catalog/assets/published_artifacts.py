"""Write the public artifacts to the public bucket, or to a local directory
without ``S3_ENDPOINT`` (``artifact_store``).

The bucket is public and served over HTTP at data.gtfs.zone, so everything
written here is world-readable by design. Nothing secret goes in, and no feed
bodies are stored - only what a catalog already publishes plus whether it
answered.

``manifest.json`` is written after every artifact: it is what a consumer polls,
so it must never advertise a hash for a file that is not up yet. ``index.html``
follows it, built from a listing of the whole bucket, so it also shows objects
other writers put there. ``datapackage.json`` is written last of all, so it never
describes files that are not up yet; the listing links to it without a row.
"""

import json
import logging
from datetime import datetime

import obstore
from dagster import AssetExecutionContext, asset
from gtfs_zone_db_models.object_store import (
    ObjectNotFound,
    ObjectStore,
)
from gtfs_zone_feed_fetch.store import Stored

from gtfs_zone_feed_catalog import artifacts
from gtfs_zone_feed_catalog.artifact_store import artifact_store
from gtfs_zone_feed_catalog.assets.check_history import SourceStatus
from gtfs_zone_feed_catalog.assets.feed_contents import FeedContent
from gtfs_zone_feed_catalog.assets.feeds import Feed, load_moved
from gtfs_zone_feed_catalog.assets.source_accounting import Accounting
from gtfs_zone_feed_catalog.catalog import Source
from gtfs_zone_feed_catalog.heartbeat import push_heartbeat
from gtfs_zone_feed_catalog.settings import settings
from gtfs_zone_feed_catalog.zips import ZipStoreSettings, read_index

log = logging.getLogger(__name__)


def _read_index(store: ObjectStore) -> list[dict]:
    """The snapshot index, or an empty one on a bucket that has none yet."""
    try:
        return json.loads(store.get(artifacts.SNAPSHOT_INDEX_KEY)).get("snapshots", [])
    except ObjectNotFound:
        return []


def write_index(store: ObjectStore, generated_at: datetime) -> int:
    """List the bucket and write index.html from it; return the object count."""
    objects = [
        artifacts.BucketObject(meta["path"], int(meta["size"]), meta["last_modified"])
        for batch in obstore.list(store.store)
        for meta in batch
        if meta["path"] not in (artifacts.INDEX_KEY, artifacts.PACKAGE_KEY)
    ]
    store.put(
        artifacts.INDEX_KEY,
        artifacts.index_document(objects, generated_at),
        content_type=artifacts.INDEX_CONTENT_TYPE,
        cache_control=artifacts.ARTIFACT_CACHE_CONTROL,
    )
    return len(objects)


def publish(
    store: ObjectStore,
    sources: list[Source],
    feeds: list[Feed],
    statuses: dict[str, SourceStatus],
    run_id: str,
    generated_at: datetime | None = None,
    contents: dict[str, FeedContent] | None = None,
    moved: dict[str, str] | None = None,
    fetched: dict[str, Stored] | None = None,
    accounting: dict[str, Accounting] | None = None,
) -> dict[str, int]:
    """Write every artifact, and return what a caller wants to report."""
    generated_at = generated_at or artifacts.utcnow()
    today = generated_at.date()

    documents = {
        "sources.json": artifacts.sources_document(sources, statuses, generated_at),
        "feeds.json": artifacts.feeds_document(
            feeds, statuses, generated_at, contents, sources, moved
        ),
        "search.json": artifacts.search_document(
            feeds, statuses, generated_at, contents, sources
        ),
        "places.json": artifacts.places_document(feeds, generated_at, contents),
        "status.json": artifacts.status_document(statuses, generated_at),
        "summary.json": artifacts.summary_document(
            sources, statuses, feeds, generated_at, contents
        ),
        "source-stats.json": artifacts.source_stats_document(
            sources, feeds, generated_at, contents, fetched, statuses, accounting
        ),
    }
    for key, body in documents.items():
        store.put(
            key,
            body,
            content_type=artifacts.ARTIFACT_CONTENT_TYPE,
            cache_control=artifacts.ARTIFACT_CACHE_CONTROL,
        )
    log.info("wrote %d artifacts to %s", len(documents), store.bucket)

    # A snapshot is written only when the day's answers differ from the last
    # snapshot's, so a quiet week costs one file rather than seven.
    index = _read_index(store)
    payload = artifacts.snapshot_payload(statuses)
    digest = artifacts.sha256(payload)
    previous = index[-1] if index else None
    wrote_snapshot = False

    if previous and previous.get("sha256") == digest:
        log.info("snapshot unchanged since %s; not writing one", previous["date"])
    else:
        key = artifacts.snapshot_key(today)
        body = artifacts.snapshot_body(payload, generated_at)
        store.put(
            key,
            body,
            content_type=artifacts.SNAPSHOT_CONTENT_TYPE,
            cache_control=artifacts.ARTIFACT_CACHE_CONTROL,
        )
        index = [entry for entry in index if entry["date"] != today.isoformat()]
        index.append(
            {
                "date": today.isoformat(),
                "key": key,
                "sha256": digest,
                "bytes": len(body),
            }
        )
        wrote_snapshot = True
        log.info("wrote snapshot %s (%d bytes)", key, len(body))

    dropped = artifacts.snapshots_to_delete(
        index,
        today,
        daily_days=settings.snapshot_daily_days,
        weekly_days=settings.snapshot_weekly_days,
    )
    for key in dropped:
        store.delete(key)
    if dropped:
        index = [entry for entry in index if entry["key"] not in set(dropped)]
        log.info("pruned %d snapshots", len(dropped))

    index.sort(key=lambda entry: entry["date"])
    index_body = artifacts.dumps({"snapshots": index})
    store.put(
        artifacts.SNAPSHOT_INDEX_KEY,
        index_body,
        content_type=artifacts.ARTIFACT_CONTENT_TYPE,
        cache_control=artifacts.ARTIFACT_CACHE_CONTROL,
    )

    # After every artifact: the manifest is what a consumer polls, so it must
    # never advertise a hash for a file that is not up yet.
    described = documents | {artifacts.SNAPSHOT_INDEX_KEY: index_body}
    manifest = artifacts.manifest_document(described, generated_at, run_id)
    store.put(
        artifacts.MANIFEST_KEY,
        manifest,
        content_type=artifacts.ARTIFACT_CONTENT_TYPE,
        cache_control=artifacts.ARTIFACT_CACHE_CONTROL,
    )
    indexed = write_index(store, generated_at)
    store.put(
        artifacts.PACKAGE_KEY,
        artifacts.package_document(
            described | {artifacts.MANIFEST_KEY: manifest}, generated_at
        ),
        content_type=artifacts.ARTIFACT_CONTENT_TYPE,
        cache_control=artifacts.ARTIFACT_CACHE_CONTROL,
    )

    return {
        "sources": len(sources),
        "feeds": len(feeds),
        "snapshots": len(index),
        "snapshots_pruned": len(dropped),
        "snapshot_written": int(wrote_snapshot),
        "bytes": sum(len(body) for body in documents.values()),
        "indexed": indexed,
    }


def read_fetched() -> dict[str, Stored]:
    """The schedule bucket's index, or none without the bucket."""
    zip_settings = ZipStoreSettings()
    if not zip_settings.s3_endpoint:
        return {}
    return read_index(ObjectStore(zip_settings))


@asset(
    description=(
        "sources, feeds, search, places, status, summary, source stats, snapshot, "
        "manifest, bucket index and Data Package descriptor"
    ),
    # Ordering only: source-stats.json reads the index feed_fetch writes.
    deps=["feed_fetch"],
)
def published_artifacts(
    context: AssetExecutionContext,
    sources: list[Source],
    feeds: list[Feed],
    check_history: dict[str, SourceStatus],
    feed_contents: dict[str, FeedContent],
    source_accounting: dict[str, Accounting],
) -> None:
    store = artifact_store()
    metadata = publish(
        store,
        sources,
        feeds,
        check_history,
        context.run_id,
        contents=feed_contents,
        moved=load_moved() if settings.database_url else {},
        fetched=read_fetched(),
        accounting=source_accounting,
    )
    heartbeat = push_heartbeat(settings)
    context.add_output_metadata(
        {"bucket": store.bucket, "heartbeat": heartbeat, **metadata}
    )
