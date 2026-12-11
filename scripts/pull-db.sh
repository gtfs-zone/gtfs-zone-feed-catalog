#!/usr/bin/env bash
# Copy the cluster's feed-id and history tables into the local Postgres
# container (compose.yaml), then migrate them to this checkout's head.
set -euo pipefail

CLUSTER_SSH=${CLUSTER_SSH:-kcfam}
CLUSTER_KUBECONFIG=${CLUSTER_KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
CLUSTER_NAMESPACE=${CLUSTER_NAMESPACE:-gtfs}
CLUSTER_DATABASE=${CLUSTER_DATABASE:-feed_catalog}

# This repo's tables and its Alembic version table (alembic/env.py's
# VERSION_TABLE); Dagster's stay behind.
tables=$(uv run python -c '
from gtfs_zone_feed_catalog.history.models import Base
names = [*Base.metadata.tables, "alembic_version_feed_catalog"]
print(" ".join(f"-t public.{name}" for name in names))
')

docker compose up -d --wait db

kubectl="KUBECONFIG=$CLUSTER_KUBECONFIG kubectl -n $CLUSTER_NAMESPACE"
pod="\$($kubectl get pod -l cnpg.io/cluster=postgres,cnpg.io/instanceRole=primary -o name)"
ssh "$CLUSTER_SSH" "$kubectl exec -i $pod -c postgres -- pg_dump -U postgres \
    -d $CLUSTER_DATABASE --no-owner --no-acl --clean --if-exists $tables" |
    docker compose exec -T db psql -q -v ON_ERROR_STOP=1 --single-transaction \
        -U feed_catalog -d feed_catalog

if [ -f .env ]; then
    uv run --env-file .env alembic upgrade head
else
    uv run alembic upgrade head
fi
