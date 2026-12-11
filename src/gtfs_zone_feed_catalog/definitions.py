"""Dagster entrypoint. The code server and ``dagster dev`` both load this module.

Assets are collected by walking ``gtfs_zone_feed_catalog.assets``, so adding an
asset is adding a module. ``automation`` gives each its code version and
automation condition: the catalogs on a 09:00 UTC cron, everything else eager,
so a materialization by hand flows downstream like the daily one. The
automation sensor evaluates them. ``daily_catalog`` is a job over all of them
but ``divisions``, to run everything from the UI; ``divisions`` has its own
weekly job. Nothing retries a run: the UI's re-execute button is the retry
mechanism. The other sensor, ``run_failure_alert``, only reports failed runs
in every code location.

With ``ZIPS_S3_ENDPOINT`` set, asset values live in the schedule bucket
(``io_manager.StoreIOManager``), so any asset can be rerun after a rollout.
Without it, as in a local run, they live under ``DAGSTER_HOME/storage``
(``io_manager.LocalIOManager``, filled by ``make pull-state``), ``feed_fetch``
and ``feed_facts`` fail rather than store an empty value, and the automation
sensor starts stopped.
"""

from dagster import (
    AssetSelection,
    AutomationConditionSensorDefinition,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)
from gtfs_zone_db_models.object_store import ObjectStore

from gtfs_zone_feed_catalog import assets
from gtfs_zone_feed_catalog.automation import load_assets
from gtfs_zone_feed_catalog.failure_alert import run_failure_alert
from gtfs_zone_feed_catalog.io_manager import LocalIOManager, StoreIOManager
from gtfs_zone_feed_catalog.zips import ZipStoreSettings

ALL_ASSETS = load_assets(assets)

zip_settings = ZipStoreSettings()
in_cluster = bool(zip_settings.s3_endpoint)

daily_catalog = define_asset_job(
    "daily_catalog",
    selection=AssetSelection.all() - AssetSelection.assets("divisions"),
    description="Ingest every catalog, check every endpoint, publish the artifacts",
)

# Running by default, because the alternative is a toggle that exists only in
# Dagster's database: a fresh deploy would come up with it off and nothing
# anywhere would say so. This repo has been bitten by configuration that lives
# only in a UI's database before. Stopped locally, so a dev server left up
# does not crawl every catalog at 09:00.
catalog_automation = AutomationConditionSensorDefinition(
    "catalog_automation",
    target=AssetSelection.all(),
    default_status=(
        DefaultSensorStatus.RUNNING if in_cluster else DefaultSensorStatus.STOPPED
    ),
)

# Overture releases about monthly; a run with no new release writes nothing.
# The heavy tag keeps it out of the sites runs that read the file.
weekly_divisions = define_asset_job(
    "weekly_divisions",
    selection=AssetSelection.assets("divisions"),
    description="Rebuild the division file from a new Overture release",
    tags={"gtfs.zone/memory": "heavy"},
)

weekly_divisions_schedule = ScheduleDefinition(
    name="weekly_divisions_schedule",
    job=weekly_divisions,
    cron_schedule="0 6 * * 1",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.RUNNING,
)

resources = {
    "io_manager": StoreIOManager(ObjectStore(zip_settings))
    if in_cluster
    else LocalIOManager()
}

defs = Definitions(
    assets=ALL_ASSETS,
    resources=resources,
    jobs=[daily_catalog, weekly_divisions],
    schedules=[weekly_divisions_schedule],
    sensors=[catalog_automation, run_failure_alert],
)
