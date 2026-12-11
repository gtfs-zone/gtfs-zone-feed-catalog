"""Local runs: pulled asset values, the local IO manager and the local artifact
directory."""

import importlib.util
import pickle
from pathlib import Path

import pytest
from dagster import AssetKey, asset, instance_for_test, materialize
from gtfs_zone_db_models.object_store import (
    ObjectStore,
    ObjectStoreSettings,
    get_object_store,
)
from obstore.store import MemoryStore

from gtfs_zone_feed_catalog.artifact_store import LocalObjectStore, artifact_store
from gtfs_zone_feed_catalog.assets.published_artifacts import publish
from gtfs_zone_feed_catalog.io_manager import LocalIOManager
from gtfs_zone_feed_catalog.settings import settings
from tests.test_published_artifacts import DAY_ONE, FEEDS, ROWS, UP

SCRIPT = Path(__file__).parent.parent / "scripts" / "pull_state.py"
spec = importlib.util.spec_from_file_location("pull_state", SCRIPT)
assert spec is not None and spec.loader is not None
pull_state = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pull_state)


def test_a_bucket_key_maps_to_the_filesystem_io_managers_path(tmp_path):
    assert pull_state.local_path("dagster/feeds.pickle", tmp_path) == (
        tmp_path / "feeds"
    )
    assert pull_state.local_path("dagster/a/b.pickle", tmp_path) == (
        tmp_path / "a" / "b"
    )
    assert pull_state.local_path("gtfs/index.json", tmp_path) is None
    assert pull_state.local_path("dagster/notes.txt", tmp_path) is None
    assert pull_state.local_path("dagster/../x.pickle", tmp_path) is None


def test_a_pulled_value_loads_as_a_downstream_input(tmp_path):
    bucket = ObjectStore(ObjectStoreSettings(), store=MemoryStore())
    bucket.put("dagster/upstream.pickle", pickle.dumps({"a": 1}))
    bucket.put("dagster/readme.txt", b"not a value")

    with instance_for_test(temp_dir=str(tmp_path)) as instance:
        storage = Path(instance.storage_directory())
        copied = pull_state.pull(bucket, storage)
        assert [path for path, _ in copied] == [storage / "upstream"]

        @asset
        def upstream() -> dict[str, int]:
            raise AssertionError("not run: its value was pulled")

        @asset
        def downstream(upstream: dict[str, int]) -> int:
            return upstream["a"] + 1

        result = materialize(
            [upstream, downstream],
            resources={"io_manager": LocalIOManager()},
            selection=["downstream"],
            instance=instance,
        )
        assert result.output_for_node("downstream") == 2
        assert pickle.loads((storage / "downstream").read_bytes()) == 2


def test_a_cluster_only_asset_fails_locally_and_keeps_the_pulled_value(tmp_path):
    with instance_for_test(temp_dir=str(tmp_path)) as instance:
        pulled = Path(instance.storage_directory()) / "feed_fetch"
        pulled.parent.mkdir(parents=True, exist_ok=True)
        pulled.write_bytes(pickle.dumps({"pulled": 1}))

        @asset(key=AssetKey("feed_fetch"))
        def feed_fetch() -> dict:
            return {}

        result = materialize(
            [feed_fetch],
            resources={"io_manager": LocalIOManager()},
            instance=instance,
            raise_on_error=False,
        )
        assert not result.success
        (failure,) = result.get_step_failure_events()
        assert "runs only in the cluster" in str(failure.step_failure_data.error)
        assert pickle.loads(pulled.read_bytes()) == {"pulled": 1}


def test_without_s3_endpoint_artifacts_go_to_a_local_directory(tmp_path, monkeypatch):
    monkeypatch.setenv("S3_ENDPOINT", "")
    monkeypatch.setattr(settings, "artifacts_dir", str(tmp_path / "out"))

    store = artifact_store()
    assert isinstance(store, LocalObjectStore)

    publish(store, ROWS, FEEDS, UP, "run-1", DAY_ONE)
    written = {p.name for p in (tmp_path / "out").iterdir()}
    assert {"feeds.json", "manifest.json", "index.html"} <= written


@pytest.fixture
def fresh_store_cache():
    get_object_store.cache_clear()
    yield
    get_object_store.cache_clear()


def test_with_s3_endpoint_artifacts_go_to_the_bucket(monkeypatch, fresh_store_cache):
    monkeypatch.setenv("S3_ENDPOINT", "http://localhost:3900")
    monkeypatch.setenv("S3_BUCKET", "data.example")

    store = artifact_store()
    assert not isinstance(store, LocalObjectStore)
    assert store.bucket == "data.example"
