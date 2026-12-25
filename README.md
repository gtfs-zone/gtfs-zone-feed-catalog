# gtfs-zone-feed-catalog

[![CI](https://img.shields.io/github/actions/workflow/status/gtfs-zone/gtfs-zone-feed-catalog/check.yml?branch=main&label=CI)](https://github.com/gtfs-zone/gtfs-zone-feed-catalog/actions/workflows/check.yml?query=branch%3Amain) [![License: AGPL-3.0-or-later](https://img.shields.io/badge/license-AGPL--3.0--or--later-blue)](LICENSE.txt) [![Container image](https://img.shields.io/badge/image-ghcr.io-blue?logo=docker&logoColor=white)](https://github.com/gtfs-zone/gtfs-zone-feed-catalog/pkgs/container/gtfs-zone-feed-catalog)

Dagster pipeline that inventories the world of GTFS. It ingests the Transitland
Atlas DMFR corpus, the Mobility Database, the FTA National Transit Database's
GTFS weblinks and Transitous' feed lists daily, checks whether each feed
endpoint still answers, keeps the history in Postgres, and publishes public JSON
artifacts to object storage at `data.gtfs.zone`.

## Overview

Every consumer used to ship its own copy of a build-time feed catalog with no
liveness signal. This replaces that: one pipeline produces `sources.json`,
`feeds.json`, `search.json`, `status.json`, `summary.json`, `source-stats.json`
and a `manifest.json` consumers poll to decide whether to refetch, plus
deduplicated dated snapshots. `dataset.json` describes the bucket for
<https://gtfs.zone/data/>, in the format documented at
<https://gtfs.zone/data/format/>.

Every schedule is downloaded once a day with a conditional GET, and the latest
body per URL is kept in a private bucket for the apps that read schedules; that
GET is also the URL's check. Realtime URLs are checked with a HEAD request,
falling back to a ranged GET when the origin rejects HEAD.

`timetable-sites` (`globe.gtfs.zone`) is the frontend for these artifacts, and
`feed-list` mirrors them.

## Running Locally

```bash
make env             # creates .env from .env.example
uv sync
uv run dagster dev
```

Fill `MOBILITY_DB_REFRESH_TOKEN` in `.env`, and point `TRANSITLAND_ATLAS_PATH`
at a sibling checkout of `transitland/transitland-atlas` so runs read the DMFR
corpus from disk rather than the GitHub API.

Without `DATABASE_URL` the run still works and still publishes; it just keeps no
history. Without `MOBILITY_DB_REFRESH_TOKEN` it runs on Transitland, the NTD
and Transitous alone. Neither is an error, so a first local run needs neither.

Locally `feed_fetch` and `feed_facts` fail (the schedule zips stay in the
cluster), and the automation sensor starts stopped. To work on anything after
them, start from the cluster's state: see "Trying a change on the cluster's
state" in [CONTRIBUTING.md](CONTRIBUTING.md).

## Migrations

The history tables are this repo's, with this repo's Alembic. Dagster's own run
and event storage lives in the same database and creates itself, and `env.py`
filters autogenerate down to this repo's tables so a revision here cannot
propose dropping any of Dagster's. Dagster migrates itself with Alembic too, so
this repo's revision is recorded in `alembic_version_gtfs_zone_feed_catalog` rather than
the default `alembic_version`, which is Dagster's.

```bash
DATABASE_URL=postgresql://... uv run alembic upgrade head
DATABASE_URL=postgresql://... uv run alembic revision --autogenerate -m "what changed"
```

## Development

```bash
uv sync              # install dependencies
ruff check .         # lint
ruff format .        # format
uv run pytest        # tests
pre-commit install   # install git hooks (run once after clone)
```

Tests run against no services: `respx` for the catalog APIs and the endpoint
checks, obstore's `MemoryStore` for the bucket, SQLite for the history tables.
