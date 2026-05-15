#!/usr/bin/env bash
# Idempotent registration of the Debezium PostgreSQL source connector for
# app.counterparty -> counterparties.v1 (compacted, keyed by id).
#
# Re-runs are safe: uses PUT /connectors/{name}/config (create-or-update).
#
# Usage:
#   scripts/register-debezium-counterparty.sh
# Env vars:
#   CONNECT_URL  Connect REST endpoint (default: http://localhost:8083)
#   CONFIG       Path to connector JSON (default: connect/debezium-counterparty.json)
#
# Prerequisites (one-time): scripts/postgres-cdc-bootstrap.sql applied to
# fx_settle, and postgresql.conf has wal_level=logical (requires PG restart).

set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONFIG="${CONFIG:-$(dirname "$0")/../connect/debezium-counterparty.json}"

if ! command -v jq >/dev/null 2>&1; then
    echo "jq is required (brew install jq)" >&2
    exit 1
fi

NAME=$(jq -r .name "$CONFIG")
BODY=$(jq .config "$CONFIG")

echo "Registering connector '$NAME' at $CONNECT_URL"
curl -fsS -X PUT \
    -H "Content-Type: application/json" \
    --data "$BODY" \
    "$CONNECT_URL/connectors/$NAME/config" \
    | jq -r '.name + " -> " + (.config["connector.class"])'

echo
echo "Status:"
curl -fsS "$CONNECT_URL/connectors/$NAME/status" | jq '{name, connector: .connector.state, tasks: [.tasks[] | {id, state, worker_id}]}'
