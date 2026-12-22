# Contributing to gtfs-zone-feed-catalog

<!-- project-files:start -->
This Project welcomes contributions, suggestions, and feedback. All
contributions, suggestions, and feedback you submitted are accepted under the
[Project's license](./LICENSE.txt). You represent that if you do not own
copyright in the code that you have the authority to submit it under the
[Project's license](./LICENSE.txt). All feedback, suggestions, or contributions
are not confidential.

## Becoming a maintainer

Maintainers review and merge pull requests and decide on the direction of the
Project, as described in the [Governance document](./GOVERNANCE.md). Anyone
who contributes regularly through pull requests and shares the goal of simple,
reliable tools for transit operators can ask to become one, by opening an
issue or by writing to a maintainer listed in
[MAINTAINERS.md](./MAINTAINERS.md). The current maintainers decide by
consensus, and the new maintainer adds their name to MAINTAINERS.md in a pull
request.

Based on [GitHub's Minimum Viable Governance (MVG)](https://github.com/github/MVG).
Licensed under the [CC-BY 4.0 License](https://creativecommons.org/licenses/by/4.0/).
<!-- project-files:end -->

## Commit Message Guidelines

This project uses [Conventional Commits](https://www.conventionalcommits.org/) to automate versioning and changelog generation.

### Using Commitizen

Instead of `git commit`, use:

```bash
cz commit -- -s
```

This will prompt you to fill out the commit message following the conventional format. `git commit -s` also works, as long as the message is valid.

`cz` is [Commitizen](https://commitizen-tools.github.io/commitizen/). Install it with:

```bash
uv tool install commitizen
```

### Commit Message Format

Each commit message consists of a **type**, an optional **scope**, and a **subject**:

```
<type>(<scope>): <subject>
```

#### Types

- `feat`: A new feature (triggers minor version bump)
- `fix`: A bug fix (triggers patch version bump)
- `docs`: Documentation only changes
- `style`: Changes that don't affect the meaning of the code (white-space, formatting, etc)
- `refactor`: A code change that neither fixes a bug nor adds a feature
- `perf`: A performance improvement
- `test`: Adding missing tests or correcting existing tests
- `build`: Changes that affect the build system or external dependencies
- `ci`: Changes to CI configuration files and scripts
- `chore`: Other changes that don't modify src or test files
- `revert`: Reverts a previous commit

#### Breaking Changes

Add `BREAKING CHANGE:` in the commit body or add `!` after the type/scope to trigger a major version bump (minor while the version is `0.x`):

```bash
feat!: remove support for old API
```

### Examples

```bash
feat(checks): fall back to a ranged GET
fix(publish): write the manifest last
docs: update installation instructions
refactor: simplify the config loader
```

### Sign-off

Every commit is signed off (`git commit -s`), certifying the [Developer Certificate of Origin](https://developercertificate.org/) as in other OpenRail Association projects. To sign off commits already on a branch, run `git rebase --signoff main`.

## Versioning

Releases are made with [release-please](https://github.com/googleapis/release-please). On every push to `main` it opens or updates a release PR that bumps the version in `pyproject.toml`, `uv.lock` and `.release-please-manifest.json` from the Conventional Commits since the last release, and adds them to `CHANGELOG.md`. While the version is `0.x`, a breaking change bumps the minor version.

Merging the release PR tags the release (`v0.31.0`) and creates the GitHub release.

Pushing a version tag triggers `.github/workflows/build.yml`, which builds the image, pushes it to `ghcr.io/gtfs-zone/gtfs-zone-feed-catalog:vX.Y.Z`, and records the digest in [gtfs-zone-infra](https://github.com/gtfs-zone/gtfs-zone-infra) for ArgoCD to roll out.

## Development Workflow

1. Create a feature branch from `main`
2. Make your changes
3. Commit using `cz commit -- -s` (this ensures proper commit format and the [sign-off](#sign-off))
4. Push your branch and create a pull request
5. After merge to `main`, merge the release PR when ready to release

CI installs the Python and uv versions in `.mise.toml`. Run `mise install` ([mise](https://mise.jdx.dev/)) to get the same ones.

## Trying a change on the cluster's state

A change to `feeds`, `feed_contents` or an artifact can be run locally on the
cluster's last values in minutes, without downloading a schedule. Once:

1. `make env`, then in `.env` set `DAGSTER_HOME` to an absolute path (this
   checkout's `dagster_home/` is gitignored) and `PULL_S3_ACCESS_KEY` /
   `PULL_S3_SECRET_KEY` to the read-only key on the schedule bucket. Leave
   `S3_ENDPOINT` and `ZIPS_S3_ENDPOINT` blank.
2. `make pull-db`: the cluster's feed ids and history into a local Postgres
   (`compose.yaml`, port 5433), migrated to this checkout.
3. `make pull-state`: the cluster's asset values into `DAGSTER_HOME/storage`.
   It prints the deployed version; a value whose dataclass changed since then
   fails to load until its upstream is materialized locally.

Then, after each change, run the changed asset and everything downstream of
it:

```bash
uv run dagster asset materialize -m gtfs_zone_feed_catalog.definitions --select 'feeds*'
ls local-artifacts/
```

`--select 'feed_contents*'` starts one step earlier, `--select
published_artifacts` reruns only the artifacts. The artifacts land in
`ARTIFACTS_DIR` (`local-artifacts/`), never in a bucket; compare them with
`https://data.gtfs.zone/`. `feed_fetch` and `feed_facts` fail locally: they
need the schedule zips, which stay in the cluster. `make pull-db` again resets
the local database.

## Changing gtfs-zone-db-models

The ORM models and Alembic migrations live in [gtfs-zone-db-models](https://github.com/gtfs-zone/gtfs-zone-db-models) and are not edited here. A schema change is:

1. A commit in gtfs-zone-db-models
2. A new tag in gtfs-zone-db-models, pushed to GitHub
3. A bump of the `gtfs-zone-db-models` tag in `pyproject.toml` here (and in each other consumer), then `uv lock`

## Git Hooks

Hooks are defined in `.pre-commit-config.yaml` and run by [prek](https://github.com/j178/prek). Install them once per clone:

```bash
uv tool install prek
prek install
```

- **pre-commit**: Runs the repo's checks
- **commit-msg**: Validates commit message format using commitizen

If your commit message doesn't follow the conventional format, the commit will be rejected with a helpful error message.
