#!/usr/bin/env bash
# Idempotent registration of the HDFS3 sink connector for
# trades.raw.v1, trades.enriched.v1, alerts.v1 -> /fx/raw/<topic>/dt=.../hour=...
#
# Re-runs are safe: PUT /connectors/{name}/config (create-or-update).
#
# Usage:
#   scripts/register-hdfs-sink.sh
# Env vars:
#   CONNECT_URL  Connect REST endpoint (default: http://localhost:8083)
#   CONFIG       Path to connector JSON
#                (default: connect/hdfs-sink-trades.json)
#
# Prerequisites (one-time):
#   1. NameNode + 2 DataNodes are healthy:
#        docker compose -f docker-compose.yml -f docker-compose.hadoop.yml up -d namenode datanode-1 datanode-2
#   2. /fx/raw exists in HDFS:
#        scripts/hdfs-bootstrap.sh
#   3. The Connect container has HADOOP_USER_NAME=root in its env so
#      the HDFS client identifies as root (set in docker-compose.yml).

set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONFIG="${CONFIG:-$(dirname "$0")/../connect/hdfs-sink-trades.json}"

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
