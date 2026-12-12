"""The catalog's chain: what the automation sensor requests, and when."""

from datetime import UTC, datetime

from dagster import (
    AssetKey,
    AssetMaterialization,
    DagsterInstance,
    Definitions,
    evaluate_automation_conditions,
)

from gtfs_zone_feed_catalog import assets
from gtfs_zone_feed_catalog.assets import feeds as feeds_module
from gtfs_zone_feed_catalog.automation import load_assets, source_version
from gtfs_zone_feed_catalog.definitions import defs

BEFORE = datetime(2026, 9, 1, 8, 59, tzinfo=UTC)
AFTER = datetime(2026, 9, 1, 9, 1, tzinfo=UTC)
NOON = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)

ALL = {key.to_user_string() for key in defs.resolve_asset_graph().get_all_asset_keys()}
DOWNSTREAM_OF_FEEDS = {
    "feeds",
    "history_retention",
    "source_overlap",
    "published_artifacts",
}


def _materialized_instance() -> DagsterInstance:
    instance = DagsterInstance.ephemeral()
    for key in ALL:
        instance.report_runless_asset_event(AssetMaterialization(key))
    return instance


def _requested(result) -> set[str]:
    return {key for key in ALL if result.get_num_requested(AssetKey(key))}


def _materialize(instance: DagsterInstance, keys: set[str]) -> None:
    for key in keys:
        instance.report_runless_asset_event(AssetMaterialization(key))


def _after_the_daily_chain(defs: Definitions = defs) -> tuple[DagsterInstance, object]:
    """An instance and cursor after one whole 09:00 chain has materialized."""
    instance = _materialized_instance()
    cursor = evaluate_automation_conditions(
        defs=defs, instance=instance, evaluation_time=BEFORE
    ).cursor
    cursor = evaluate_automation_conditions(
        defs=defs, instance=instance, cursor=cursor, evaluation_time=AFTER
    ).cursor
    _materialize(instance, ALL - {"divisions"})
    settled = evaluate_automation_conditions(
        defs=defs, instance=instance, cursor=cursor, evaluation_time=NOON
    )
    assert settled.total_requested == 0
    return instance, settled.cursor


def test_every_asset_carries_its_module_source_as_code_version():
    graph = defs.resolve_asset_graph()
    assert graph.get(AssetKey("feeds")).code_version == source_version(feeds_module)
    assert all(graph.get(AssetKey(key)).code_version for key in ALL)


def test_the_daily_tick_requests_every_asset_but_divisions():
    instance = _materialized_instance()
    first = evaluate_automation_conditions(
        defs=defs, instance=instance, evaluation_time=BEFORE
    )
    assert first.total_requested == 0

    tick = evaluate_automation_conditions(
        defs=defs, instance=instance, cursor=first.cursor, evaluation_time=AFTER
    )
    assert _requested(tick) == ALL - {"divisions"}


def test_a_hand_materialization_flows_downstream_only():
    instance, cursor = _after_the_daily_chain()
    instance.report_runless_asset_event(AssetMaterialization("feeds"))
    after = evaluate_automation_conditions(
        defs=defs, instance=instance, cursor=cursor, evaluation_time=NOON
    )
    assert _requested(after) == DOWNSTREAM_OF_FEEDS - {"feeds"}


def test_a_failed_asset_holds_everything_after_it():
    instance = _materialized_instance()
    cursor = evaluate_automation_conditions(
        defs=defs, instance=instance, evaluation_time=BEFORE
    ).cursor
    cursor = evaluate_automation_conditions(
        defs=defs, instance=instance, cursor=cursor, evaluation_time=AFTER
    ).cursor
    _materialize(
        instance,
        {
            "mobility_database",
            "ntd",
            "transitland_atlas",
            "transitous",
            "sources",
            "source_accounting",
            "feed_fetch",
        },
    )
    cursor = evaluate_automation_conditions(
        defs=defs, instance=instance, cursor=cursor, evaluation_time=NOON
    ).cursor
    # endpoint_checks failed; feed_facts then materialized in a run of its own.
    _materialize(instance, {"feed_facts"})
    held = evaluate_automation_conditions(
        defs=defs, instance=instance, cursor=cursor, evaluation_time=NOON
    )
    assert _requested(held) == set()

    _materialize(instance, {"endpoint_checks"})
    released = evaluate_automation_conditions(
        defs=defs, instance=instance, cursor=held.cursor, evaluation_time=NOON
    )
    assert _requested(released) == ALL - {
        "divisions",
        "mobility_database",
        "ntd",
        "transitland_atlas",
        "transitous",
        "sources",
        "source_accounting",
        "feed_fetch",
        "feed_facts",
        "endpoint_checks",
    }


def _with_changed_versions(*changed: str) -> Definitions:
    return Definitions(
        assets=[
            asset.map_asset_specs(
                lambda spec: (
                    spec.replace_attributes(code_version="changed")
                    if spec.key.to_user_string() in changed
                    else spec
                )
            )
            for asset in load_assets(assets)
        ]
    )


def test_a_code_change_reruns_assets_after_feed_facts_only():
    instance, cursor = _after_the_daily_chain()
    rolled_out = evaluate_automation_conditions(
        defs=_with_changed_versions("feeds", "feed_fetch", "feed_facts", "sources"),
        instance=instance,
        cursor=cursor,
        evaluation_time=NOON,
    )
    assert _requested(rolled_out) == DOWNSTREAM_OF_FEEDS
