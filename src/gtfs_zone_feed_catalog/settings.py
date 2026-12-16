from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # extra="ignore": the .env also carries the S3_* keys gtfs-zone-db-models's
    # ObjectStoreSettings reads, which are not this model's to declare.
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    # Check history and Dagster run storage, in one database. Dagster owns and
    # creates its own tables; `source`, `endpoint`, `feed` and the rest of
    # `history.models` are this repo's, under this repo's Alembic, and collide
    # with none of Dagster's.
    database_url: str = ""

    # A local checkout of the DMFR corpus is preferred in development; empty
    # falls back to the GitHub tree API, which is what runs in the cluster.
    transitland_atlas_path: str = ""
    transitland_atlas_repo: str = "transitland/transitland-atlas"
    transitland_atlas_ref: str = "main"

    # Long-lived refresh token, exchanged for a short-lived access token at the
    # start of each run. Never logged, at either end of the exchange.
    mobility_db_refresh_token: str = ""
    mobility_db_base_url: str = "https://api.mobilitydatabase.org/v1"

    # Transitous' repository tarball, read for its feeds/*.json. Empty skips it.
    transitous_url: str = (
        "https://codeload.github.com/public-transport/transitous/tar.gz/refs/heads/main"
    )

    # FTA's NTD GTFS weblinks dataset, a bare GET of its SODA3 view. Empty
    # skips it. The token is optional, sent as X-App-Token, and never logged.
    ntd_weblinks_url: str = (
        "https://data.transportation.gov/api/v3/views/2u7n-ub22/query.json"
    )
    ntd_app_token: str = ""

    # Endpoint checking. Ten thousand outbound requests from one home IP is a
    # monitor only if it stays polite: a global cap, one request at a time per
    # host, and a pause between them.
    check_concurrency: int = 16
    check_per_host_delay_seconds: float = 1.0
    check_timeout_seconds: float = 30.0
    # Named so an origin operator who sees us in their logs can find out who we
    # are and how to complain.
    check_user_agent: str = (
        "gtfs-zone-feed-catalog/0.1"
        " (+https://sites.gtfs.zone; GTFS catalog reachability check)"
    )

    # Schedule downloads (feed_fetch). Same per-host rule and User-Agent as the
    # checks; fewer in flight, since each holds a temp file of up to
    # fetch_max_bytes. Larger bodies are abandoned after the headers.
    fetch_concurrency: int = 8
    fetch_max_bytes: int = 2_000_000_000
    # A body that is not a zip (an HTML error page, a JSON API answer) is
    # stored only up to this size.
    fetch_body_max_bytes: int = 1_000_000
    # Where downloads are written before upload; empty is the system temp dir.
    fetch_workdir: str = ""

    # Facts of each stored zip (feed_facts): this many worker processes, each
    # holding one zip in fetch_workdir and capped at facts_worker_memory bytes
    # of address space. The largest feeds (SKI+, DELFI) peak under 1 GB.
    facts_workers: int = 4
    facts_worker_memory: int = 3_000_000_000

    # duckdb's memory_limit for the divisions build (duckdb syntax). The pod
    # has no limit, so duckdb would otherwise take 80% of the node.
    divisions_memory: str = "4GB"

    # Retention. Both are load-bearing: one 40Gi Garage volume holds every
    # snapshot, and endpoint_state grows with every up/down flap. The absent
    # window covers sources, endpoints and feeds alike.
    state_retention_days: int = 400
    source_absent_retention_days: int = 90
    snapshot_daily_days: int = 30
    snapshot_weekly_days: int = 365

    # Where timetable-sites publishes its content report
    # (`_data/v1/_content/index.json` and one file per shard): what each
    # schedule's download held. Empty skips it.
    content_report_base: str = "https://sites.gtfs.zone/"

    # Gatus external endpoint pushed after a successful publish. Gatus pages when
    # no push arrives within its heartbeat interval, which covers a failed run, a
    # dead daemon and a schedule that never fired alike. Empty URL disables it.
    gatus_url: str = ""
    gatus_endpoint_key: str = "data_catalog-publish"
    gatus_token: str = ""

    # Telegram chat a failed Dagster run in any code location is posted to, and
    # the UI the message links to. An empty token disables the posts.
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    dagster_url: str = "https://dagster.gtfs.zone"

    # The object store the published artifacts are written to is configured by
    # gtfs_zone_db_models.object_store.ObjectStoreSettings, off the same .env:
    # S3_ENDPOINT, S3_BUCKET, S3_ACCESS_KEY, S3_SECRET_KEY, S3_REGION. Not
    # mirrored here, so nothing can point the writer and the reader at
    # different buckets by accident. The schedule store is the same settings
    # class under a ZIPS_ prefix: see zips.ZipStoreSettings.

    # Where published_artifacts writes when S3_ENDPOINT is unset, as a local
    # run does: a directory, relative to the working directory or absolute.
    artifacts_dir: str = "local-artifacts"


settings = Settings()
