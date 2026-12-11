"""Copy the cluster's asset values (``dagster/*.pickle`` in the schedule bucket)
into the local ``DAGSTER_HOME/storage``, in the layout and format of Dagster's
filesystem IO manager, so a local run can materialize any downstream asset.

Reads with the read-only key in ``PULL_S3_ACCESS_KEY`` / ``PULL_S3_SECRET_KEY``.
Without ``PULL_S3_ENDPOINT``, opens a tunnel to the cluster's Garage over
``ssh $CLUSTER_SSH`` and ``kubectl port-forward`` for the copy.
"""

import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from gtfs_zone_db_models.object_store import ObjectStore, ObjectStoreSettings
from pydantic_settings import SettingsConfigDict

PREFIX = "dagster/"
SUFFIX = ".pickle"
TUNNEL_PORT = 13900


class PullSettings(ObjectStoreSettings):
    """The schedule bucket, read with the read-only key from PULL_S3_*."""

    model_config = SettingsConfigDict(
        env_prefix="PULL_", env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    s3_bucket: str = "gtfs-zips"


def local_path(key: str, storage: Path) -> Path | None:
    """Where the filesystem IO manager keeps the value a bucket key holds:
    ``dagster/a/b.pickle`` to ``storage/a/b``. None for any other key."""
    if not key.startswith(PREFIX) or not key.endswith(SUFFIX):
        return None
    parts = key[len(PREFIX) : -len(SUFFIX)].split("/")
    if not all(parts) or ".." in parts:
        return None
    return storage.joinpath(*parts)


def pull(store: ObjectStore, storage: Path) -> list[tuple[Path, int]]:
    """Copy every ``dagster/*.pickle`` into storage; return each path and size."""
    copied = []
    for key in sorted(store.list_prefix(PREFIX)):
        path = local_path(key, storage)
        if path is None:
            continue
        body = store.get(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_name(path.name + ".partial")
        partial.write_bytes(body)
        partial.replace(path)
        copied.append((path, len(body)))
    return copied


def dagster_home() -> Path:
    """DAGSTER_HOME from the environment or .env, which dagster dev also reads."""
    value = os.environ.get("DAGSTER_HOME", "")
    env_file = Path(".env")
    if not value and env_file.exists():
        for line in env_file.read_text().splitlines():
            name, _, rest = line.partition("=")
            if name.strip() == "DAGSTER_HOME":
                value = rest.strip().strip("\"'")
    if not value or not Path(value).is_absolute():
        sys.exit("Set DAGSTER_HOME in .env to an absolute path, e.g. $PWD/dagster_home")
    return Path(value)


def kubectl(command: str) -> str:
    """A kubectl call in the cluster's namespace, as a remote shell command."""
    kubeconfig = os.environ.get("CLUSTER_KUBECONFIG", "/etc/rancher/k3s/k3s.yaml")
    namespace = os.environ.get("CLUSTER_NAMESPACE", "gtfs")
    return f"KUBECONFIG={kubeconfig} kubectl -n {namespace} {command}"


def ssh(remote: str, *options: str) -> list[str]:
    """An ssh call running a shell command on the cluster host."""
    return ["ssh", *options, os.environ.get("CLUSTER_SSH", "kcfam"), remote]


def deployed_version() -> str:
    """The catalog version the cluster runs, or "unknown"."""
    script = (
        "import importlib.metadata as m; print(m.version('gtfs-zone-feed-catalog'))"
    )
    try:
        result = subprocess.run(
            ssh(kubectl(f'exec deploy/feed-catalog-code -- python -c "{script}"')),
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        )
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    return result.stdout.strip() or "unknown"


def local_version() -> str:
    try:
        return subprocess.run(
            ["git", "describe", "--tags", "--always", "--dirty"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "unknown"


@contextmanager
def tunnel() -> Iterator[str]:
    """Garage's S3 port on localhost, through ssh and kubectl port-forward."""
    # The port-forward ends when ssh's stdin closes, not only when ssh does.
    forward = kubectl(f"port-forward svc/garage {TUNNEL_PORT}:3900")
    remote = f"{forward} & pid=$!; cat >/dev/null; kill $pid"
    local = f"{TUNNEL_PORT}:localhost:{TUNNEL_PORT}"
    command = ssh(remote, "-o", "ExitOnForwardFailure=yes", "-L", local)
    process = subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    )
    try:
        # kubectl prints "Forwarding from ..." once the port is open.
        assert process.stdout is not None
        if not process.stdout.readline().startswith("Forwarding"):
            sys.exit("the tunnel to Garage did not open; is ssh to the cluster set up?")
        yield f"http://localhost:{TUNNEL_PORT}"
    finally:
        assert process.stdin is not None
        process.stdin.close()
        process.wait(timeout=30)


def main() -> None:
    storage = dagster_home() / "storage"
    pull_settings = PullSettings()
    if not pull_settings.s3_access_key or not pull_settings.s3_secret_key:
        sys.exit("Set PULL_S3_ACCESS_KEY and PULL_S3_SECRET_KEY in .env")

    deployed, here = deployed_version(), local_version()
    print(f"cluster runs {deployed}; this checkout is {here}")
    if deployed != "unknown" and here != f"v{deployed}":
        print(
            f"  a value whose shape changed since v{deployed} fails to load:"
            " check out that tag, or materialize its upstream locally"
        )

    if pull_settings.s3_endpoint:
        copied = pull(ObjectStore(pull_settings), storage)
    else:
        with tunnel() as endpoint:
            settings = pull_settings.model_copy(update={"s3_endpoint": endpoint})
            copied = pull(ObjectStore(settings), storage)

    for path, size in copied:
        print(f"{size:>12,}  {path}")
    print(f"{len(copied)} values into {storage}")


if __name__ == "__main__":
    main()
