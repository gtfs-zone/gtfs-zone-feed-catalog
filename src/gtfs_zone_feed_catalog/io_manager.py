"""Where asset values are kept between runs.

In the cluster, pickled into the schedule bucket under ``dagster/``
(``StoreIOManager``), so a run after a rollout can still load what an earlier
run materialized. Locally, pickled under ``DAGSTER_HOME/storage``
(``LocalIOManager``), where ``make pull-state`` copies the cluster's values.
"""

import pickle

from dagster import (
    ConfigurableIOManagerFactory,
    Failure,
    InitResourceContext,
    InputContext,
    IOManager,
    OutputContext,
)
from dagster._core.storage.fs_io_manager import PickledObjectFilesystemIOManager
from gtfs_zone_db_models.object_store import ObjectStore

PREFIX = "dagster/"

# Assets that read or write the schedule bucket's zips, which stay in the
# cluster. A local value for them comes from make pull-state only.
CLUSTER_ONLY = frozenset({"feed_fetch", "feed_facts"})


class StoreIOManager(IOManager):
    def __init__(self, store: ObjectStore) -> None:
        self._store = store

    @staticmethod
    def key(context: InputContext | OutputContext) -> str:
        return PREFIX + "/".join(context.get_asset_identifier()) + ".pickle"

    def handle_output(self, context: OutputContext, obj: object) -> None:
        body = pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)
        self._store.put(
            self.key(context), body, content_type="application/octet-stream"
        )
        context.add_output_metadata({"pickle_bytes": len(body)})

    def load_input(self, context: InputContext) -> object:
        return pickle.loads(self._store.get(self.key(context)))


class LocalPickleIOManager(PickledObjectFilesystemIOManager):
    """Dagster's filesystem IO manager, refusing to store a cluster-only asset,
    so a local run never replaces a pulled value with an empty one."""

    def handle_output(self, context: OutputContext, obj: object) -> None:
        if context.has_asset_key:
            name = context.asset_key.to_user_string()
            if name in CLUSTER_ONLY:
                raise Failure(
                    f"{name} runs only in the cluster (ZIPS_S3_ENDPOINT is unset); "
                    "make pull-state copies its value"
                )
        super().handle_output(context, obj)


class LocalIOManager(ConfigurableIOManagerFactory):
    """``LocalPickleIOManager`` under the instance's storage directory."""

    def create_io_manager(self, context: InitResourceContext) -> IOManager:
        assert context.instance is not None
        return LocalPickleIOManager(base_dir=context.instance.storage_directory())
