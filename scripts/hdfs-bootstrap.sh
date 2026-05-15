#!/usr/bin/env bash
# One-time HDFS bootstrap for the Kafka Connect HDFS3 sink (SLC-17).
#
# Creates the topics dir + logs dir under root and grants 777 so that the
# Connect worker (identifying as root via HADOOP_USER_NAME) can write Parquet
# files. Idempotent: re-runs are safe.
#
# Usage:
#   scripts/hdfs-bootstrap.sh
# Env vars:
#   NAMENODE_CONTAINER  HDFS NameNode container (default: namenode)

set -euo pipefail

NAMENODE_CONTAINER="${NAMENODE_CONTAINER:-namenode}"

run() {
    docker exec "$NAMENODE_CONTAINER" hdfs dfs "$@"
}

echo "Bootstrapping HDFS layout via $NAMENODE_CONTAINER..."

run -mkdir -p /fx/raw
run -mkdir -p /fx/logs
run -chmod -R 777 /fx

echo
echo "HDFS /fx layout:"
run -ls -R /fx
