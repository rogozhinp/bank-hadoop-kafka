#!/usr/bin/env bash
# SLC-20: spark-submit driver for the DailyVolumesJob.
#
# Builds analytics-job-*.jar (if missing), copies it into the spark-client
# container, and submits to YARN (cluster mode).
#
# Usage:
#   scripts/spark-submit-daily-volumes.sh 2026-05-10
# Env vars:
#   SPARK_CLIENT  Spark client container (default: spark-client)
#   MASTER        Spark master URL       (default: yarn)
#   DEPLOY_MODE   Spark deploy mode      (default: cluster)
#   PG_DRIVER     Postgres JDBC coords   (default: org.postgresql:postgresql:42.7.4)
#
# Prerequisites:
#   - YARN ResourceManager + NodeManagers up (docker-compose.hadoop.yml)
#   - hive-metastore up (job uses .enableHiveSupport())
#   - SLC-18 external tables created
#   - SLC-19 managed ACID table created
#   - Host Postgres reachable from spark executors at host.docker.internal
#     (override DB_URL in spark.executorEnv.DB_URL if needed)

set -euo pipefail

DT="${1:-}"
if [ -z "$DT" ]; then
    echo "usage: $0 YYYY-MM-DD" >&2
    exit 2
fi

SPARK_CLIENT="${SPARK_CLIENT:-spark-client}"
MASTER="${MASTER:-yarn}"
DEPLOY_MODE="${DEPLOY_MODE:-cluster}"
PG_DRIVER="${PG_DRIVER:-org.postgresql:postgresql:42.7.4}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JAR_GLOB="$ROOT/analytics-job/build/libs/analytics-job-*.jar"

# Build if no jar yet.
if ! ls $JAR_GLOB >/dev/null 2>&1; then
    echo "No JAR found, building :analytics-job:jar..."
    "$ROOT/gradlew" :analytics-job:jar
fi

JAR_HOST=$(ls $JAR_GLOB | head -n1)
JAR_NAME=$(basename "$JAR_HOST")

echo "Copying $JAR_NAME -> $SPARK_CLIENT:/tmp/"
docker cp "$JAR_HOST" "$SPARK_CLIENT:/tmp/$JAR_NAME"

echo "Submitting DailyVolumesJob for dt=$DT (master=$MASTER, deploy=$DEPLOY_MODE)..."
docker exec "$SPARK_CLIENT" /opt/spark/bin/spark-submit \
    --master "$MASTER" \
    --deploy-mode "$DEPLOY_MODE" \
    --class com.bank.fx.analytics.DailyVolumesJob \
    --packages "$PG_DRIVER" \
    --conf spark.sql.catalogImplementation=hive \
    --conf spark.executorEnv.DB_URL="${DB_URL:-jdbc:postgresql://host.docker.internal:5432/fx_settle}" \
    --conf spark.executorEnv.DB_USER="${DB_USER:-fx}" \
    --conf spark.executorEnv.DB_PASSWORD="${DB_PASSWORD:-fx}" \
    "/tmp/$JAR_NAME" \
    --dt "$DT"
