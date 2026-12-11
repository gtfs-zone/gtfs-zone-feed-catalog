"""Where published_artifacts writes: the public bucket when ``S3_ENDPOINT`` is
set, else a local directory (``ARTIFACTS_DIR``), so a local run never writes to
a live bucket."""

import logging
from pathlib import Path

import obstore
from gtfs_zone_db_models.object_store import (
    ObjectStore,
    ObjectStoreError,
    ObjectStoreSettings,
    get_object_store,
)
from obstore.exceptions import BaseError
from obstore.store import LocalStore

from gtfs_zone_feed_catalog.settings import settings

log = logging.getLogger(__name__)


class LocalObjectStore(ObjectStore):
    """An ObjectStore over a directory. Puts drop the content type and cache
    control: LocalStore cannot store object attributes."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        super().__init__(
            ObjectStoreSettings(s3_bucket=str(directory)),
            store=LocalStore(directory),
        )

    def put(
        self,
        key: str,
        body: bytes,
        *,
        content_type: str = "application/zip",
        cache_control: str | None = None,
    ) -> None:
        del content_type, cache_control
        try:
            obstore.put(self.store, key, body, use_multipart=False)
        except (BaseError, OSError) as exc:
            raise ObjectStoreError(f"put {key!r} failed: {exc}") from exc


def artifact_store() -> ObjectStore:
    """The public bucket when S3_ENDPOINT is set, else ARTIFACTS_DIR."""
    if ObjectStoreSettings().s3_endpoint:
        return get_object_store()
    directory = Path(settings.artifacts_dir).resolve()
    log.info("S3_ENDPOINT is unset; writing artifacts to %s", directory)
    return LocalObjectStore(directory)
