#!/usr/bin/env bash
# SLC-21: idempotent bootstrap of the HBase counterparty profile schema.
#
# Pipes hbase/counterparty-profile.hbase into `hbase shell` inside the
# hbase-master container. Re-runs are safe -- the script disables and
# drops the table before recreating, so the CF settings + pre-split
# layout are always exactly what the file declares.
#
# Usage:
#   scripts/hbase-bootstrap.sh
# Env vars:
#   HBASE_CONTAINER  HBase Master container (default: hbase-master)
#   SCRIPT           HBase shell script     (default: hbase/counterparty-profile.hbase)
#
# Prerequisites:
#   - zookeeper-hbase + namenode + hbase-master + hbase-regionserver healthy
#       docker compose -f docker-compose.yml -f docker-compose.hadoop.yml up -d
#         zookeeper-hbase namenode datanode-1 datanode-2 hbase-master hbase-regionserver

set -euo pipefail

HBASE_CONTAINER="${HBASE_CONTAINER:-hbase-master}"
SCRIPT="${SCRIPT:-$(dirname "$0")/../hbase/counterparty-profile.hbase}"

if [ ! -f "$SCRIPT" ]; then
    echo "schema file not found: $SCRIPT" >&2
    exit 1
fi

echo "Applying $(basename "$SCRIPT") via hbase shell @ $HBASE_CONTAINER..."
docker exec -i "$HBASE_CONTAINER" hbase shell -n < "$SCRIPT"
