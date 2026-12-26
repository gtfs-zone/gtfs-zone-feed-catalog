## v0.32.0 (2026-12-26)

### Feat

- describe data.gtfs.zone with a Data Package descriptor
- point dataset.json at its schema
- publish dataset.json for data.gtfs.zone

### Fix

- name globe.gtfs.zone in the User-Agent and defaults

## v0.31.0 (2026-12-23)

### Feat

- **licenses**: keep a feed's schedule and realtime licenses apart, so a no on one does not block the other
- publish each feed's license flags, SPDX id and attribution

### Fix

- **deps**: db-models v0.4.1, so a store that starts late does not fail the catalogs

## v0.30.2 (2026-12-17)

### Fix

- read the sites content report from its data path

## v0.30.1 (2026-12-13)

### Fix

- read each schedule upload back and delete it when its sha256 differs

## v0.30.0 (2026-12-12)

### Feat

- start local runs from the cluster's state

### Fix

- fail feed_fetch and feed_facts when ZIPS_S3_ENDPOINT is unset
- hold eager assets until every dependency has updated since the cron

## v0.29.0 (2026-12-11)

### Feat

- chain the catalog assets with declarative automation

### Fix

- record nothing new when check_history reruns on the same checks

## v0.28.0 (2026-12-11)

### Feat

- index.html listing every object in the public bucket

## v0.27.0 (2026-12-09)

### Feat

- places.json with every division a feed is in

## v0.26.0 (2026-12-08)

### BREAKING CHANGE

- the `localities` asset, its job and schedule and
`LOCALITIES_MEMORY` are renamed `divisions`, `weekly_divisions`,
`weekly_divisions_schedule` and `DIVISIONS_MEMORY`.

### Feat

- place tags from Overture divisions

## v0.25.1 (2026-12-08)

### Fix

- **checks**: a non-http URL on a skipped row is unsupported

## v0.25.0 (2026-12-06)

### Feat

- **sources**: each row carries its catalog's describing fields as given
- **transitland**: a schedule with only static_historic URLs is a row with no URL
- **source-stats**: entries read, kept and excluded by reason per catalog
- **sources**: keep entries whose URL is not http(s), marked unsupported_url

### Fix

- **transitland**: read a feed's authorization as its authentication_type
- **fetch**: keep fingerprint files in the orphan sweep, raise facts_workers to 4

## v0.24.0 (2026-12-02)

### Feat

- **source-stats**: listings of every feed by catalogs, with levels
- **feeds**: join rows on identity only, link feeds by reference

## v0.23.0 (2026-12-01)

### Feat

- **feeds**: feed ids from the oldest member's identity
- **sources**: read Transitland supersedes_ids and Mobility Database redirects

## v0.22.1 (2026-11-30)

## v0.22.0 (2026-11-29)

### Feat

- **sources**: Transitous region feed lists as a catalog, replacing rt-api's
- **feeds**: overlaps carry per agency counts of segments and stops found in the other feed

## v0.21.0 (2026-11-27)

### Feat

- **feeds**: overlaps keep a shared agency only when its fingerprint edge containment reaches 0.01, scores in feeds.json

## v0.20.1 (2026-11-25)

### Fix

- **deps**: feed-fetch v0.8.1, capped facts workers use Arrow's system memory pool

## v0.20.0 (2026-11-25)

### Feat

- **artifacts**: agencyKeys in feeds.json, each agency's normalized name in the order of agencies

## v0.19.0 (2026-11-25)

### Feat

- **facts**: agency fingerprints beside each zip as gtfs/<sha256>.fingerprint.parquet, backfilled for zips overlaps can pair

### Refactor

- **urls**: normalize_url and is_absolute from feed-fetch v0.7.0

## v0.18.0 (2026-11-22)

### Feat

- **artifacts**: publish source-stats.json

## v0.17.0 (2026-11-22)

### Feat

- **facts**: municipality tags from the stored locality file, appended to search.json pt with Overture credited

## v0.16.1 (2026-11-22)

### Fix

- **feeds**: a cleaned hash joins only schedules with trips

## v0.16.0 (2026-11-22)

### Feat

- **feeds**: cleaned-hash joins, agencies and overlaps per feed, asset values in the schedule bucket

## v0.15.0 (2026-11-22)

### Feat

- **localities**: duckdb memory limit from LOCALITIES_MEMORY, feed-fetch v0.4.0
- **localities**: weekly job building the Overture locality file into the schedule bucket

## v0.14.0 (2026-11-21)

### Feat

- **alerts**: post failed Dagster runs in every code location to Telegram

## v0.13.0 (2026-11-21)

### Feat

- **overlap**: source_overlap asset shows catalog overlap in the Dagster UI

## v0.12.1 (2026-11-21)

### Fix

- **ntd**: read the weblinks dataset with one bare GET

## v0.12.0 (2026-11-19)

### Feat

- **facts**: feed_facts scans every stored zip, feed_contents and feeds read it

### Fix

- **facts**: gtfs-zone-feed-fetch v0.1.1, facts of feeds with unknown language codes keep their languages

## v0.11.0 (2026-11-19)

### Feat

- **search**: place tags from the content report as pt in search.json

## v0.10.0 (2026-11-16)

### Feat

- **feed-fetch**: download every schedule once a day into the gtfs-zips bucket

## v0.9.0 (2026-11-12)

### Feat

- **published-artifacts**: send Cache-Control with every object

## v0.8.0 (2026-11-05)

### Feat

- db-models v0.3.0 over obstore, drop boto3 and the bucket_cors asset

## v0.7.1 (2026-11-01)

### Fix

- **feeds**: pair Transitland realtime feeds with their operator's only schedule

## v0.7.0 (2026-10-31)

### Feat

- **feeds**: group byte-identical schedules and subtitle feeds that share a name

### Fix

- **feeds**: group rows whose URLs differ only by a leading www.

## v0.6.0 (2026-10-28)

### Feat

- **feeds**: record the feed an absent feed's members joined and publish it as moved in feeds.json

### Fix

- **feeds**: group and cross-link rows whose URLs differ only in http/https

## v0.5.1 (2026-10-27)

### Fix

- **catalog**: add https:// to URLs without a scheme
- **deps**: upgrade packages with published security advisories

## v0.5.0 (2026-10-18)

### Feat

- **status**: mark down feeds and rows no check has ever seen up

## v0.4.0 (2026-10-10)

### Feat

- **pages**: romanize feed page slugs in every script

## v0.3.0 (2026-10-02)

### Feat

- ingest the FTA NTD GTFS weblinks as a catalog

## v0.2.2 (2026-10-02)

## v0.2.1 (2026-10-01)

## v0.2.0 (2026-10-01)

### BREAKING CHANGE

- the module is now gtfs_zone_feed_catalog

### Feat

- **feeds**: partial state, catalog-first names and search.json
- **artifacts**: credit the catalogs and carry feed licenses
- **contents**: record cape-flier's content report per URL and publish it
- **pages**: publish crawlable feed pages and sitemap
- **cors**: allow localhost:8080-8090 on the artifact bucket
- **artifacts**: publish feeds.json
- **feeds**: per-URL endpoint history and logical feeds
- **heartbeat**: push a Gatus heartbeat after each successful publish
- **schedule**: run the daily schedule by default
- the catalog pipeline
- scaffold the geometry-car repo

### Fix

- **bucket-cors**: allow the localhost ports the Vite apps actually use
- **published-artifacts**: depend on bucket_cors for ordering only
- **history**: widen source.name to text; add a limit run config to endpoint_checks for trial runs
- **endpoint-checks**: take a global slot only after the host lock, and time the request alone
- **check-history**: start a new source's failure count at zero
- **endpoint-checks**: strip catalog URLs and record any per-URL error as a failed check
- **mobility-database**: split failing pages and skip records the API cannot serve
- **bucket-cors**: one CORS rule per origin so Garage sends a single allowed origin
- **mobility-database**: page gtfs_rt_feeds at its 1000-row limit
- **alembic**: keep this repo's revision out of Dagster's version table

### Refactor

- rename the package to gtfs-zone-feed-catalog
