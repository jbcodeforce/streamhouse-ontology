#!/usr/bin/env bash
# Build the c360 ontology into its own database (c360_ontology) on the local pgvector container.
# Sources: the dbt project of streamhouse_c360_demo, the DDL of its raw CDC tables, and the Schema Registry
# value subjects of its domain tables (Kafka Connect and log topics excluded; Debezium envelope subjects
# cdc.public.* excluded, the DDL gives the flat columns; the chat history and three tiny lookup tables whose
# registry schema is named just "Record" are left out too). No table declares a WATERMARK, so every table
# gets Confluent Cloud's default (event time $rowtime, SOURCE_WATERMARK()). Extra arguments go to streamhouse-build.
# Embeddings need EMBEDDING_URL and EMBEDDING_MODEL (a served 384-dimension model, e.g. oMLX): put them in the .env at the
# repository root (see .env.example); the c360 file's DATABASE_URL is not used, --db-url is passed below.
# The c360 .env is used only for the registry credentials; --db-url always wins over its DATABASE_URL.
set -euo pipefail
cd "$(dirname "$0")/.."

NAME="${NAME:-streamhouse-ontology-pg}"
PG_USER="${PG_USER:-ontology}"
PG_PASSWORD="${PG_PASSWORD:-ontology}"
PORT="${PORT:-5433}"
DB="${DB:-c360_ontology}"
C360="${C360:-../../../streamhouse_c360_demo}"
ENV_FILE="$C360/apps/backend/.env"

../scripts/start_postgresql.sh >/dev/null
if ! container exec "$NAME" psql -U "$PG_USER" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$DB'" | grep -q 1; then
  container exec "$NAME" psql -U "$PG_USER" -d postgres -c "CREATE DATABASE $DB" >/dev/null
fi

# Export the c360 settings: a variable already set in the shell (for example credentials of another
# registry from ~/.confluent/.env) would otherwise win over the file, since dotenv does not override.
set -a; source "$ENV_FILE"; set +a

# domain value subjects: everything registered except Kafka Connect internals and the log topic
subjects="$(curl -sf -u "$SCHEMA_REGISTRY_API_KEY:$SCHEMA_REGISTRY_API_SECRET" "$SCHEMA_REGISTRY_URL/subjects" |
  python3 -c 'import json,sys; print(" ".join(s for s in json.load(sys.stdin) if s.endswith("-value") and not s.startswith(("my_connect","log_payload","agent_conversations","company_profile","consent_drop_reason","enroll_drop_reason","cdc.public."))))')"
subject_args=()
for s in $subjects; do subject_args+=(--schema-subject "$s"); done

uv run streamhouse-build --dbt-path "$C360/pipelines" "${subject_args[@]}" \
  --flink-sql "$C360/flink_sqls/cdc_public_accounts.sql" --flink-sql "$C360/flink_sqls/cdc_public_customers.sql" \
  --flink-sql "$C360/flink_sqls/cdc_public_transactions.sql" --replace --confluent-cloud-defaults \
  --db-url "postgresql://$PG_USER:$PG_PASSWORD@localhost:$PORT/$DB" "$@"
