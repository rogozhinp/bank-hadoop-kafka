#!/usr/bin/env bash
# Idempotent Hive bootstrap (SLC-18):
#   - creates database `fx`
#   - creates EXTERNAL tables raw_trades / enriched_trades / alerts over the
#     Parquet output of the HDFS3 sink (SLC-17)
#   - runs MSCK REPAIR on each so the metastore picks up dt=*/hour=*
#     partitions that have already landed in HDFS
#
# Re-runs are safe: CREATE TABLE is preceded by DROP IF EXISTS (EXTERNAL
# tables don't delete data on drop -- see hive/external-tables.hql) and
# MSCK REPAIR only ADDS new partitions. Run again any time after new
# Parquet files land in /fx/raw to refresh the partition catalog.
#
# Usage:
#   scripts/hive-bootstrap.sh
# Env vars:
#   HIVE_CONTAINER  HiveServer2 container (default: hive-server2)
#   DDL_FILE        HQL script to apply (default: hive/external-tables.hql)
#
# Prerequisites:
#   - hive-metastore + hive-server2 are healthy:
#       docker compose -f docker-compose.yml -f docker-compose.hadoop.yml up -d hive-metastore hive-server2
#   - HDFS already has /fx/raw (created by scripts/hdfs-bootstrap.sh)

set -euo pipefail

HIVE_CONTAINER="${HIVE_CONTAINER:-hive-server2}"
DDL_FILE="${DDL_FILE:-$(dirname "$0")/../hive/external-tables.hql}"

if [ ! -f "$DDL_FILE" ]; then
    echo "DDL file not found: $DDL_FILE" >&2
    exit 1
fi

echo "Applying $DDL_FILE via beeline @ $HIVE_CONTAINER..."

docker exec -i "$HIVE_CONTAINER" \
    beeline -u "jdbc:hive2://localhost:10000" --silent=false --showHeader=true \
    < "$DDL_FILE"
