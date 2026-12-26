# Architecture

## Assets

Assets live one per module under `src/gtfs_zone_feed_catalog/assets/`, in dependency
order:

| Asset | What it does |
|---|---|
| `transitland_atlas` | Parse the DMFR corpus: a sibling checkout in dev, the GitHub tree API in the cluster; a feed's `authorization.type` sets its rows' `authentication_type` (2 for `header`, 1 for any other), so keyed URLs are never checked; a schedule with only `static_historic` URLs is a static row with no URL, listed but never checked or fetched |
| `mobility_database` | Exchange the refresh token at `POST /v1/tokens/access`, then page `/v1/gtfs_feeds` and `/v1/gtfs_rt_feeds` |
| `ntd` | FTA's NTD GTFS weblinks, one GET of the SODA3 view (`NTD_WEBLINKS_URL`); one static row per NTD id and normalized weblink; a weblink that is not http(s) is kept as given |
| `transitous` | Transitous' region files (`feeds/*.json`), read in memory from one GET of the repository tarball (`TRANSITOUS_URL`); one row per GTFS or GTFS-RT source, id `transitous:<region>/<name>:<kind>`, place from the region code; GBFS, SIRI and NeTEx skipped, a non-http(s) URL kept as given. A `mobility-database` / `transitland-atlas` source has no URL and references that catalog's feed; a `skip: true` source is kept with its `skip_reason` and neither checked nor fetched |
| `sources` | One row per source kind, ids namespaced by catalog, cross-linked by URL with http and https unified; Transitous rows whose references name no listed row are dropped |
| `source_accounting` | Per catalog: entries `read`, `kept` (made a row of `sources`) and `excluded` by reason, `read = kept + sum(excluded)`. Each catalog asset returns a `Listing` (rows and their `Tally`). Reasons: `spec:<spec>` (GBFS, SIRI, NeTEx), `noId`, `noName`, `noUrl`, `noReferenceId`, `repeated` (an NTD record per reporting mode, a DMFR feed id in two files), `unreadable` (an MDB record the API fails to return), `danglingReference` (a Transitous reference to a feed no catalog row lists, mostly GBFS) |
| `feed_fetch` | Conditional GET of every static URL; the latest body per URL in the private schedule bucket (see [Schedule store](#schedule-store)); the response is that URL's check |
| `endpoint_checks` | HEAD (ranged GET on fallback) every download URL `feed_fetch` did not request; size (static only), `Last-Modified`, `ETag` |
| `check_history` | Fold the checks into one answer per source; record each URL's check and state changes in Postgres |
| `feed_facts` | Scan every stored zip once per sha256 (`gtfs_zone_feed_fetch.facts.scan`, in memory-capped workers): feed_info, service range, agencies, counts, languages, location and place tags (Overture divisions and municipalities from a copy of the stored division file), the cleaned-data hash, kept as `gtfs/<sha256>.facts.json`, and the agency fingerprints from the same scan as `gtfs/<sha256>.fingerprint.parquet`; a zip with current facts and no fingerprint is scanned again only when `overlaps` could pair it |
| `feed_contents` | What each schedule's download held (ok, not_zip, missing_files, ...; feed_info, service range, counts, place tags): from `feed_facts`, else timetable-sites's content report; recorded per URL, with outcome changes |
| `feeds` | Group rows into logical feeds (one per transit system) with persisted, sticky ids; agencies and overlaps per feed (shared agencies confirmed by fingerprint edges); metadata: cleaned-hash joins, overlap counts (`overlaps_scored`) and every rename against the stored name |
| `source_overlap` | Feeds with a schedule by catalog combination, and per catalog pair the feeds, schedule URLs and bodies (sha256) both list; metadata in the Dagster UI only |
| `history_retention` | Delete old `endpoint_state`, `endpoint_content_state` and `endpoint_version` rows, and absent sources, endpoints and feeds, past their window |
| `published_artifacts` | Write the JSON artifacts and dated snapshots to the public bucket, then `index.html` from a listing of it, then `datapackage.json`; reads `gtfs/index.json` for `source-stats.json` |
| `divisions` | Own weekly job (`weekly_divisions`, a heavy run): when Overture has a release newer than the stored one, build the division file (`gtfs_zone_feed_fetch.divisions.build`) into the schedule bucket for the place tags of `feed_facts` |

## Runs

Declarative automation chains the assets (`automation.py`); the
`catalog_automation` sensor evaluates them and runs by default.

- The four catalog assets: `on_cron("0 9 * * *")` (UTC).
- Every other asset but `divisions`: `eager()`, so a materialization by hand
  flows downstream in the same run, like the 09:00 one. Each also waits until
  every one of its dependencies has updated since the latest 09:00 tick
  (`all_deps_updated_since_cron`): an asset that fails holds everything after
  it, instead of letting it run on yesterday's value beside today's.
- The assets after `feed_facts` (`feed_contents`, `feeds`, `source_overlap`,
  `history_retention`, `published_artifacts`): also `code_version_changed()`,
  so a rollout that changes one reruns it and what is downstream of it,
  once the same wait is over.
  `feed_fetch`, `endpoint_checks` and `feed_facts` never rerun for a code
  change.
- An asset's code version is the sha256 of its module's source. A change to
  a module it imports (`artifacts.py`) does not count: materialize by hand.
- `daily_catalog` is a job over every asset but `divisions`, to run
  everything from the UI; `weekly_divisions` runs `divisions` on Mondays.
- With `ZIPS_S3_ENDPOINT` set, a schedule bucket error fails `feed_fetch`,
  `feed_facts` and `published_artifacts` rather than giving an empty value.
- A rerun on the same input records nothing new: `check_history` skips a
  check whose `checked_at` is not newer than the endpoint's `last_checked`,
  and `feed_contents` writes a state row only on an outcome change.

## Local runs

A local run starts from the cluster's state rather than from scratch:

- `make pull-db`: `pg_dump` of this repo's tables (`history.models` and
  `alembic_version_feed_catalog`) from the cluster's Postgres primary over
  `ssh` and `kubectl exec`, restored into the `compose.yaml` container
  (port 5433) in one transaction, then `alembic upgrade head`.
- `make pull-state`: every `dagster/<asset>.pickle` in the schedule bucket
  copied as is to `DAGSTER_HOME/storage/<asset>`, where Dagster's
  filesystem IO manager reads it. Read with a read-only key (`PULL_S3_*`);
  without `PULL_S3_ENDPOINT`, over an `ssh` tunnel and `kubectl
  port-forward` to Garage. It prints the deployed version: a value whose
  dataclass changed since then fails to load until its upstream is
  materialized locally.
- Without `ZIPS_S3_ENDPOINT`, `io_manager.LocalIOManager` keeps asset values
  under `DAGSTER_HOME/storage` and fails `feed_fetch` and `feed_facts`
  rather than store their empty value over a pulled one: the zips stay in
  the cluster. The automation sensor starts stopped.
- Without `S3_ENDPOINT`, `published_artifacts` writes to `ARTIFACTS_DIR`
  (`artifact_store.py`), never to a bucket. `source-stats.json` then has no
  fetch stats, and `feeds` matches overlaps by agency name only.

## Artifacts

The published documents, all shaped in `artifacts.py`:

| Artifact | What it holds |
|---|---|
| `feeds.json` | One entry per logical feed: `members` (row ids), `urls` (role to URLs, best first), `state`, `roleState`, `auth` (roles only behind a key), `unsupported` (roles whose every URL is not http(s): ftp, a path, an encrypted secret; never checked or fetched), `staticBytes`, `lastModified`, `since`, `neverUp` (down, and never seen up by any check), `content` (last download's outcome and, when ok, service range, publisher, version and counts), `licenses` (members' license URLs), `license` and `realtimeLicense` (see [Licenses](#licenses)), `catalogLinks` (members' Transitland / Mobility Database pages and Transitous region files), `agencies` and `agencyCount` (over every scheduled URL, one per normalized name, sorted by it), `agencyKeys` (those normalized names, same order: lowercase, no accents or punctuation, spaces collapsed; what `overlaps` and agency pages match on), `overlaps` (`feedId`, `kind`: `contains` / `containedIn` / `shares`, shared `agencies`, and, when one was scored, per agency (null where unscored) `scores`, its edge containment, and `counts`: `here` and `there`, this feed's and the other's `segments` (edges), `segmentsFound` (those within one cell of an edge of the other feed), `stops` (cells) and `stopsFound`), `schedules` (feed ids of the schedules this feed's realtime references), `realtime` (feed ids whose realtime references this feed's schedule), `siblings` (feed ids with a realtime URL differing only in its entity-type segment), place. Top-level `moved`: an absent feed id to the present feed its members joined. What a load list reads |
| `sources.json` | The raw catalog rows, field-compatible with the old `atlas-feeds.json`; `feed_references` (what a realtime or Transitous row references), `skip_reason` (a row its catalog lists but does not use), `supersedes_ids` (Transitland: the onestop ids a feed replaces) and `redirects` (Mobility Database: the mdb ids that replace a feed) when set; `fields`, the catalog's own fields that describe the entry, as given under its names (each catalog asset's `FIELDS` lists them; never key or header values, contact emails, or fields that change with each dataset or are derived from it); `license`, what the catalog states about the row's license (see [Licenses](#licenses)) |
| `status.json` | Per-row check facts (code, error, latency, failures, since, never_up); also what a snapshot hashes |
| `search.json` | `feeds.json` cut down, with short keys, to what a feed picker lists and searches: name, subtitle, alt names (rows', operators', agencies'), place, place tags (`pt`: the countries, regions and municipalities of the feed's stations, from `feed_contents`, minus the place's parts), state, `roleState`, URLs, auth, size, date, agency count (`ac`), overlaps (`ov`: `[feedId, kind]`), `sc` (`schedules`). What every app's picker and the sites landing page fetch |
| `places.json` | The places each feed's stations are in: every division (Overture `division_area`: country, dependency, region, county, locality) that holds one, from `feed_contents`' `divisions` facts: `places`, one table sorted by kind, name and Overture id, each with kind `k`, name `n`, English name `e` and parent index `p` (left out when no feed is in the parent); `feeds`, feed id to its place indexes, most stop times first. No Overture ids (they more than double the compressed file). What a place search fetches on its first query |
| `summary.json` | Counts by catalog, kind, state and country, for rows and under `feeds` for feeds |
| `source-stats.json` | Counts per catalog, and of the feeds catalogs share. `catalogs`, per catalog: `entries` (distinct catalog feed ids), `feeds`, `scheduleFeeds`, `onlyHere` (schedule feeds no other catalog lists), `fetch` (last fetch outcome per schedule URL, from `gtfs/index.json`), `facts` (content outcome per schedule URL), `bytes` and `distinctBytes` (stored bodies, per URL and per sha256), `countries`, `license` (over entries, see [Licenses](#licenses)), and from `source_accounting`: `read`, `kept`, `excluded` (reason to count). `combinations` and `pairs` as `source_overlap` counts them. `listings`: every feed, realtime-only ones too, by the catalogs among its members, with `levels`, how many feeds stop at each: `realtime` (no schedule URL), `neverUp` (schedule never seen up), `notRead` (no content report), `readFailed`, `ended` (service end before the run's date), `current`. `duplication`: `feeds`, `multiEntry` (feeds built from more than one catalog entry), `byEvidence` (feeds where `url`, `sha256`, `cleanedHash` or `reference` evidence joins two entries; once per kind) and `entriesPerFeed`. `license`: the same counts over feeds. Rendered in the feed-list mirror's README |
| `snapshots/index.json` | The dated snapshots of `status.json`, oldest first: `date`, `key`, `bytes`, and `sha256` of the statuses alone, without the snapshot's timestamp or gzip, so it is not the file's hash |
| `manifest.json` | sha256 and size of the other JSON artifacts, the ones above; written after them |
| `index.html` | Every object in the bucket (screenshots and snapshots included; itself excluded, `datapackage.json` linked at the top instead of listed), grouped by top-level folder, with a link, size in bytes and last-modified time; plain HTML, no script; written after the manifest, from a listing of the bucket, and served at `/` |
| `datapackage.json` | The bucket's [Data Package](https://datapackage.org/standard/data-package/) (v2) descriptor for <https://gtfs.zone/data/>: `created` (when the run published), `sources` (each catalog and Overture Maps), `resources` (the JSON artifacts above, `snapshots/index.json` and `manifest.json` included, each with its size, sha256 and the opening words of its row here) and, under `gtfs_zone`, `index` (`manifest.json`), `documentation` (this section) and `generators` (this repo and gtfs-zone-feed-fetch, with the installed versions). No `licenses` (the catalogs' terms differ) and no `gtfs_zone.feed_url` (no file is per feed). Screenshots belong to another writer and are not described. Written last; not in `manifest.json`, which it hashes |

`sources.json`, `feeds.json` and `manifest.json` carry a top-level `attribution`
(`artifacts.ATTRIBUTION`): Transitland Atlas is CC-BY 4.0 and must be credited
with a link; the Mobility Database catalog and Transitous' feed lists are CC0
(Transitous is credited anyway); the NTD weblinks are a US government work,
credited to the Federal Transit Administration. Feed contents
are licensed by their publishers. `search.json` and `places.json` carry the
same block plus `places`, the credit for their place tags (Overture Maps, from
OpenStreetMap, ODbL).

### Licenses

What to do with these fields is org ADR 0014: publish a feed's schedule unless
its `license.redistributionAllowed` is `no`, and its realtime unless its
`realtimeLicense.redistributionAllowed` is `no`. `licenses.py` reads them from
what each catalog states, and infers nothing: an SPDX id or a tag never sets a
flag.

| Catalog | Read from | Fields it can give |
|---|---|---|
| Transitland Atlas | `license` | SPDX id, URL, the five flags, attribution text and instructions |
| Mobility Database | `source_info` | SPDX id (`license_id` when `license_is_spdx`, else `id`), URL, `tags`, `notes` |
| Transitous | `license` | SPDX id, URL, attribution text, publisher and its URL |
| NTD | nothing | none |

- `sources.json` row `license`: `spdx_id`, `url`, `redistribution_allowed`,
  `create_derived_product`, `commercial_use_allowed`,
  `use_without_attribution`, `share_alike_optional`, `attribution_text`,
  `attribution_instructions`, `publisher`, `publisher_url`, `id`, `tags`,
  `notes`; absent when the catalog states none. `url` is only a stated one,
  while a Transitous row's `license_url` can be the page of its SPDX id.
- `feeds.json` `license` (its schedule rows' joined) and `realtimeLicense` (its
  realtime rows'), in camelCase. A flag is `no` if any of those rows says `no`,
  else `yes` if any says `yes`, else `unknown` if any says so, and absent when
  no row gives it: absent and `unknown` both mean not known, never `yes`.
  `spdxIds`, `attributionTexts` and `attributionInstructions` list the distinct
  values. A license stated only as a URL is in `licenses`, not here.
- `source-stats.json` `license`: `stated` (with any license field), `spdxIds`
  (id to count), `attributionTexts` and `attributionInstructions` (how many
  have one), and per flag the count of each value, `unstated` when absent.
  Schedule and realtime are counted together here.

None of it is stored in the history tables.

## History storage

Storage is shaped so it does not grow with feeds x days: `endpoint_state` holds
one row per **state change**, not per check, so a URL up for a year is one row.

History is keyed by **normalized URL** (`endpoint`), because the URL is what is
checked. Catalog rows (`source`, linked by `source_endpoint`) and logical feeds
(`feed`, `feed_member`) have no stored state: both derive it from their URLs. A
row is up when all its URLs answer. A feed has a per-role state (up when any
URL for that role answers, so a consumer can load it) and an overall state (up
only when every checkable URL answers); each consumer applies its own rule.

`endpoint.sha256` is the last body `feed_fetch` downloaded, and
`endpoint_version` holds one row per change of it, so a schedule republished
daily with the same bytes adds nothing.

## Schedule store

`feed_fetch` keeps the latest body of every static URL in a private Garage
bucket (`ZIPS_S3_*`, default `gtfs-zips`), not the public one:

| Key | Contents |
|---|---|
| `gtfs/<sha256>.zip` | A zip body, stored once however many URLs serve it |
| `gtfs/<sha256>.body` | A body that is not a zip (HTML, JSON, ...), when at most `FETCH_BODY_MAX_BYTES` |
| `gtfs/<sha256>.facts.json` | `feed_facts`' scan of that zip: `version` (`FACTS_VERSION`), `outcome` (`ok`, `not_zip`, `missing_files`, `parse_error`, `memory`), `detail`, `facts` (the content report's facts; empty unless ok) |
| `gtfs/<sha256>.fingerprint.parquet` | `feed_facts`' agency fingerprints of that zip, when its facts are ok (`gtfs_zone_feed_fetch.fingerprint`): a row per agency with `agency_id`, `name`, sorted `cells` and aligned `edge_from` / `edge_to` on the 150 m grid; `version` (`FINGERPRINT_VERSION`), `cell_metres` and `reappearances` in the file metadata |
| `dagster/<asset>.pickle` | The last value of each asset, read by the next run's downstream steps (`io_manager.StoreIOManager`); without `ZIPS_S3_ENDPOINT`, `io_manager.LocalIOManager` under `DAGSTER_HOME/storage` instead, where `make pull-state` copies these |
| `divisions/divisions.parquet` | The `divisions` asset's file: Overture `division_area` countries, dependencies, regions, counties and localities, one kind per row group, each kind Hilbert-sorted, copied by `feed_facts` for its scans |
| `divisions/release.txt` | The Overture release that file was built from, written after it |
| `localities/localities.parquet` | The locality file an earlier `localities` asset wrote, no longer updated, read by timetable-sites over S3 |
| `gtfs/index.json` | `generated`, `maxBytes`, and `urls`: normalized URL to `url` (as requested), `checked`, `outcome` (`ok`, `not_modified`, `too_large`, `http_error`, `error`), `status`, `key` (the stored object, `""` when none), `sha256`, `bytes`, `kind` (`zip`, `html`, `json`, `xml`, `empty`, `unknown`), `contentType`, `etag`, `lastModified` (header values as received), `fetched` (last download), `since` (last sha256 change) |

The request is a conditional GET with the stored body's validators; a 304 or a
failure keeps the stored body. A body over `FETCH_MAX_BYTES` is abandoned after
the headers and nothing is stored for it. Each upload is read back; one whose
bytes do not hash to its sha256 is deleted, and the next run downloads it
again without validators. The index is written after the
uploads, then every object under `gtfs/` it does not reference is deleted: only the latest
body per URL is kept, and a URL no catalog lists loses its object. A facts
document lives as long as its zip. The layout is `gtfs_zone_feed_fetch.store`,
shared with the other pipelines that read the bucket.

## Logical feeds

Catalog rows stay the raw layer; `feeds` builds on top of them. A union-find
joins rows only on evidence that they are the same feed:

- a shared URL (http and https unified), any kind, any catalog;
- byte-identical schedules: scheduled URLs whose stored zip has the same
  sha256 (the same day's download);
- identical cleaned data: readable schedules with trips and the same `cleanedHash`
  (`gtfs_zone_feed_fetch.cleaned`: every GTFS file but feed_info, row and
  column order, BOM, CRLF, quoting and zip layout ignored, ids and column sets
  kept);
- a Transitous row's reference (`mdb-id`, `transitland-atlas-id`) to that
  catalog feed's rows, of either kind;
- the static and rt rows one catalog feed was split into. A Transitous
  catalog feed is the sources of one name in a region, which is how
  Transitous pairs realtime with a schedule; a realtime URL listed under more
  than one name pairs with none of them.

Evidence that one feed uses another links the two feeds in `feeds.json`
instead of joining them:

- `schedules` / `realtime`: an MDB realtime row's `feed_references` to an MDB
  static row, and a Transitland realtime feed to its operator's schedule, when
  the operator (top-level or nested in a feed) has exactly one schedule and
  every operator of the realtime feed names the same one;
- `siblings`: realtime URLs on the same host and path differing only in a
  final `vehicles`/`vehiclepositions`/`trips`/`tripupdates`/`alerts`/
  `servicealerts` segment (case, `_`/`-` and extension ignored; the query must
  match).

So a regional schedule that several agencies' realtime feeds reference stays
one feed, linked from each of theirs, and one system's realtime listed as a
row per entity type (common in the MDB) can be several realtime-only feeds
linked to the same schedule. No fuzzy name matching and no override file, so
a wrong join (PTV's nested-zip feeds sharing one download are one feed) can
only be undone by changing the rules. Names:
a Transitland operator, then a Mobility Database provider (its feed_name
becomes the feed's `subtitle`), then the schedule's own single agency or
publisher from `feed_contents`, then an NTD agency, then any row's name.
Aggregates are not renamed: their `agencies` and `overlaps` describe them.
Coordinates: any placed member.

Feeds that are not joined can overlap. A feed's agencies and station bbox are
the union over all its scheduled URLs' facts. Two feeds sharing a normalized
agency name with intersecting bboxes are candidates. When every scheduled zip
of both feeds has a fingerprint, each shared agency is scored by the edge
containment of its side with fewer edges in the other (feed-fetch
`fingerprint.containment`, edges of the union over the feed's zips) and
dropped below 0.01 (`EDGE_THRESHOLD`); otherwise it is kept unscored. A pair
with no agency left does not overlap. Of the rest, a feed whose agencies all
remain shared and are a strict subset of the other's is `containedIn` it and
the other `contains` it; otherwise both `share`. Overlaps are published, never
joined.

Feed ids (`f-<10 hex>`) go in shareable URLs. A feed's id is the first 10 hex
of sha256 of its anchor's identity (`feed_ids.py`). The anchor is the member
first seen earliest (`source.first_seen`, ties to the smaller row id), so a
join keeps the oldest member's id and a split gives each part the id it had
before the join. An absent row stays a member of its last feed until retention
deletes its `source` row; then the next oldest member is the anchor.

A row's identity is its own row id, unless it succeeds a row that is absent
from its source: it then carries that row's identity and takes its
`first_seen`. Successors are a Transitland row whose `supersedes_ids` names the
old onestop id, the one row a Mobility Database row `redirects` to, and the
only present NTD row of an `ntd_id` after the one row of it last seen before.
`source.predecessor` stores the link (the predecessor while it is listed, then
the identity it passed on), so an id outlives its predecessor's row. A
predecessor that returns takes its identity back. Accepted errors: Transitous
renames, Transitland renames without `supersedes_ids`, and an NTD agency with
several URLs swapping one keep no id.

An id no group takes any more is kept absent, with `moved_to` the feed holding
most of its members; `feeds.json` publishes these as `moved`.

Coordinates come from the Mobility Database only. DMFR carries no place data, so
Transitland-only rows are unplaced unless a cross-link supplies coordinates. NTD
rows carry a text place (US, state, city) but no coordinates; a feed with no
placed member falls back to that. The unplaced count is published and shown,
not hidden.

## Environment variables

| Variable | Description |
|---|---|
| `DATABASE_URL` | Postgres for check history and Dagster run storage |
| `DAGSTER_HOME` | Dagster instance directory; must be writable by the runtime user |
| `MOBILITY_DB_REFRESH_TOKEN` | Mobility Database refresh token; exchanged per run, never logged |
| `MOBILITY_DB_BASE_URL` | Mobility Database API base (default `https://api.mobilitydatabase.org/v1`) |
| `TRANSITLAND_ATLAS_PATH` | Sibling DMFR checkout; blank falls back to the GitHub tree API |
| `TRANSITLAND_ATLAS_REPO` | DMFR repo for the API fallback (default `transitland/transitland-atlas`) |
| `CHECK_CONCURRENCY` | Global cap on in-flight endpoint checks (default 16) |
| `CHECK_PER_HOST_DELAY_SECONDS` | Pause between requests to one host (default 1.0) |
| `CHECK_TIMEOUT_SECONDS` | Per-request timeout (default 30) |
| `CHECK_USER_AGENT` | Sent on every check and fetch; names the project and a contact URL |
| `FETCH_CONCURRENCY` | Global cap on in-flight schedule downloads (default 8); the per-host delay is `CHECK_PER_HOST_DELAY_SECONDS` |
| `FETCH_MAX_BYTES` | Largest body `feed_fetch` stores (default 2,000,000,000) |
| `FETCH_BODY_MAX_BYTES` | Largest non-zip body it stores (default 1,000,000) |
| `FETCH_WORKDIR` | Where downloads are written before upload, and zips and the division file copied for `feed_facts`; blank is the system temp dir |
| `FACTS_WORKERS` | Zips `feed_facts` scans at once, each in a process of its own (default 4) |
| `DIVISIONS_MEMORY` | duckdb `memory_limit` for the `divisions` build (default `4GB`) |
| `FACTS_WORKER_MEMORY` | Address space cap per facts worker in bytes (default 3,000,000,000); a zip over it is stored as `memory` |
| `STATE_RETENTION_DAYS` | Age at which `endpoint_state`, `endpoint_content_state` and `endpoint_version` rows are deleted (default 400) |
| `SOURCE_ABSENT_RETENTION_DAYS` | Days absent before a `source`, `endpoint` or `feed` row is deleted (default 90) |
| `SNAPSHOT_DAILY_DAYS` | Days of daily snapshots kept in full (default 30) |
| `SNAPSHOT_WEEKLY_DAYS` | Days after which snapshots thin to one per month (default 365) |
| `CONTENT_REPORT_BASE` | Where timetable-sites's `_content/index.json` is served (default `https://globe.gtfs.zone/`), the fallback for URLs `feed_facts` has nothing on; blank skips it |
| `NTD_WEBLINKS_URL` | NTD GTFS weblinks SODA3 view, fetched with a bare GET (default `https://data.transportation.gov/api/v3/views/2u7n-ub22/query.json`); blank skips it |
| `NTD_APP_TOKEN` | Optional Socrata app token, sent as `X-App-Token`; never logged |
| `TRANSITOUS_URL` | Transitous repository tarball (default `https://codeload.github.com/public-transport/transitous/tar.gz/refs/heads/main`); blank skips it |
| `GATUS_URL` | Gatus base URL; after a successful publish the run pushes a heartbeat there. Blank skips it |
| `GATUS_ENDPOINT_KEY` | Gatus external endpoint key (default `data_catalog-publish`) |
| `GATUS_TOKEN` | Bearer token for that external endpoint |
| `S3_ENDPOINT` `S3_BUCKET` `S3_ACCESS_KEY` `S3_SECRET_KEY` `S3_REGION` | Public artifact bucket; read by `gtfs_zone_db_models.object_store`, not by this repo's `Settings`; blank endpoint writes to `ARTIFACTS_DIR` |
| `ARTIFACTS_DIR` | Where `published_artifacts` writes without `S3_ENDPOINT` (default `local-artifacts`) |
| `ZIPS_S3_ENDPOINT` `ZIPS_S3_BUCKET` `ZIPS_S3_ACCESS_KEY` `ZIPS_S3_SECRET_KEY` `ZIPS_S3_REGION` | Private schedule bucket (default `gtfs-zips`); blank endpoint is a local run (see [Local runs](#local-runs)): `feed_fetch` and `feed_facts` fail, and `feeds` matches overlaps by agency name only |
| `PULL_S3_ENDPOINT` `PULL_S3_BUCKET` `PULL_S3_ACCESS_KEY` `PULL_S3_SECRET_KEY` `PULL_S3_REGION` | Read-only key on the schedule bucket for `make pull-state`, in the local `.env` only; blank endpoint tunnels to the cluster's Garage |
| `CLUSTER_SSH` `CLUSTER_KUBECONFIG` `CLUSTER_NAMESPACE` | Where `make pull-state` and `make pull-db` reach the cluster (default `kcfam`, `/etc/rancher/k3s/k3s.yaml`, `gtfs`) |
