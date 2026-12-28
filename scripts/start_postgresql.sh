#!/usr/bin/env bash
# Start (or reuse) the pgvector PostgreSQL used by the ontology store and tests,
# via Apple's `container` CLI. Idempotent. Override with NAME, PORT, IMAGE, PG_USER, PG_PASSWORD, VOLUME.
# Data lives in a named volume, so it survives container restarts and removal.
#   --reset   delete the container and its volume, then start from an empty database
set -euo pipefail

NAME="${NAME:-streamhouse-ontology-pg}"
PORT="${PORT:-5433}"
IMAGE="${IMAGE:-docker.io/pgvector/pgvector:pg17}"
PG_USER="${PG_USER:-ontology}"
PG_PASSWORD="${PG_PASSWORD:-ontology}"
VOLUME="${VOLUME:-$NAME-data}"

command -v container >/dev/null || { echo "Apple 'container' CLI not found" >&2; exit 1; }
container system status >/dev/null 2>&1 || container system start

if [[ "${1:-}" == "--reset" ]]; then
  echo "Resetting: removing container $NAME and volume $VOLUME" >&2
  container stop "$NAME" >/dev/null 2>&1 || true
  container rm "$NAME" >/dev/null 2>&1 || true
  container volume rm "$VOLUME" >/dev/null 2>&1 || true
elif [[ -n "${1:-}" ]]; then
  echo "usage: $0 [--reset]" >&2; exit 2
fi
container volume inspect "$VOLUME" >/dev/null 2>&1 || container volume create "$VOLUME" >/dev/null

state="$(container ls -a 2>/dev/null | awk -v n="$NAME" '$1 == n {print $0}')"
if [[ -z "$state" ]]; then
  container run -d --name "$NAME" \
    -e POSTGRES_USER="$PG_USER" -e POSTGRES_PASSWORD="$PG_PASSWORD" \
    -e PGDATA=/var/lib/postgresql/data/pgdata -v "$VOLUME:/var/lib/postgresql/data" \
    -p "$PORT:5432" "$IMAGE" >/dev/null
elif ! grep -q running <<<"$state"; then
  container start "$NAME" >/dev/null
fi

for _ in $(seq 30); do
  pg_isready -h localhost -p "$PORT" -U "$PG_USER" >/dev/null 2>&1 && break
  sleep 2
done
pg_isready -h localhost -p "$PORT" -U "$PG_USER"

echo "postgresql://$PG_USER:$PG_PASSWORD@localhost:$PORT/postgres"
