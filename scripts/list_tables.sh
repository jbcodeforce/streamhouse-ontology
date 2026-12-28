#!/usr/bin/env bash
# Print the row count and the first rows of every table in the ontology database.
# Usage: scripts/list_tables.sh [-n ROWS] [-t TABLE]... [DB_URL]
# DB_URL defaults to $ONTOLOGY_DB_URL, then $DATABASE_URL (no .env file is read).
# Vector columns are shown as their dimension, not their values.
set -euo pipefail

ROWS=10
TABLES=()
while getopts "n:t:h" opt; do
  case "$opt" in
    n) ROWS="$OPTARG" ;;
    t) TABLES+=("$OPTARG") ;;
    h) sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2 ;;
  esac
done
shift $((OPTIND - 1))

URL="${1:-${ONTOLOGY_DB_URL:-${DATABASE_URL:-}}}"
[[ -n "$URL" ]] || { echo "no database URL; pass it or set ONTOLOGY_DB_URL (or DATABASE_URL)" >&2; exit 1; }
command -v psql >/dev/null || { echo "psql not found" >&2; exit 1; }
[[ "$ROWS" =~ ^[0-9]+$ ]] || { echo "-n expects a number" >&2; exit 2; }

q() { psql "$URL" -X -qAt -v ON_ERROR_STOP=1 -c "$1"; }

if ((${#TABLES[@]} == 0)); then
  while IFS= read -r t; do TABLES+=("$t"); done < <(q "SELECT table_name FROM information_schema.tables
    WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY table_name")
fi

for t in "${TABLES[@]}"; do
  # vector columns become <col>_dims so the output stays readable
  cols="$(q "SELECT string_agg(CASE WHEN udt_name = 'vector'
                  THEN format('vector_dims(%I) AS %I', column_name, column_name || '_dims')
                  ELSE format('%I', column_name) END, ', ' ORDER BY ordinal_position)
             FROM information_schema.columns WHERE table_schema = 'public' AND table_name = '${t//\'/\'\'}'")"
  [[ -n "$cols" ]] || { echo "no such table: $t" >&2; exit 1; }
  count="$(q "SELECT count(*) FROM public.\"$t\"")"
  printf '\n== %s (%s rows) ==\n' "$t" "$count"
  psql "$URL" -X -q -v ON_ERROR_STOP=1 -c "SELECT $cols FROM public.\"$t\" LIMIT $ROWS"
done
