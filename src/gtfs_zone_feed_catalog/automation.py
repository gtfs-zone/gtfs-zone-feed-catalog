"""Code versions and automation conditions for every asset.

An asset's code version is the sha256 of its module's source. A change to a
module it imports (``artifacts.py``, another asset's module) does not change
it; materialize by hand after one.

The four catalogs run on a cron; every other asset is eager, so a
materialization anywhere, by the cron or by hand, flows downstream in the same
run. An eager asset waits until every one of its dependencies has updated
since the latest cron tick: an asset that failed today holds everything after
it, instead of letting it run on yesterday's value beside today's. The assets
after ``feed_facts`` also rerun when their code version changes: a rollout
that changes ``feeds.py`` reruns ``feeds`` and, eager on it,
``published_artifacts``, once the same wait is over. The download and check
assets before them never rerun for a code change: they cost hours and other
people's bandwidth.
``divisions`` has no condition; its weekly job runs it.
"""

import hashlib
import importlib
import pkgutil
from pathlib import Path
from types import ModuleType

from dagster import (
    AssetsDefinition,
    AssetSelection,
    AssetSpec,
    AutomationCondition,
    load_assets_from_modules,
)

# The small hours across North America, where most of the checked hosts are.
CATALOG_CRON = "0 9 * * *"
CATALOG_GROUP = "catalogs"
MANUAL = frozenset({"divisions"})


def source_version(module: ModuleType) -> str:
    """The sha256 of a module's source file."""
    return hashlib.sha256(Path(str(module.__file__)).read_bytes()).hexdigest()


def load_assets(package: ModuleType) -> list[AssetsDefinition]:
    """Every asset in a package, with its code version and automation condition."""
    versioned: list[AssetsDefinition] = []
    for info in pkgutil.iter_modules(package.__path__):
        module = importlib.import_module(f"{package.__name__}.{info.name}")
        version = source_version(module)
        versioned.extend(
            asset.map_asset_specs(
                lambda spec, version=version: spec.replace_attributes(
                    code_version=version
                )
            )
            for asset in load_assets_from_modules([module])
            if isinstance(asset, AssetsDefinition)
        )

    after_facts = (
        AssetSelection.assets("feed_facts")
        .downstream(include_self=False)
        .resolve(versioned)
    )

    todays_deps = AutomationCondition.all_deps_updated_since_cron(CATALOG_CRON)
    code_changed = (
        AutomationCondition.code_version_changed().since_last_handled()
        & ~AutomationCondition.in_progress()
    )

    def condition(spec: AssetSpec) -> AssetSpec:
        if spec.key.to_user_string() in MANUAL:
            return spec
        if spec.group_name == CATALOG_GROUP:
            automation = AutomationCondition.on_cron(CATALOG_CRON)
        elif spec.key in after_facts:
            automation = (AutomationCondition.eager() | code_changed) & todays_deps
        else:
            automation = AutomationCondition.eager() & todays_deps
        return spec.replace_attributes(automation_condition=automation)

    return [asset.map_asset_specs(condition) for asset in versioned]
