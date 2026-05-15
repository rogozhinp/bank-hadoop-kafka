#!/usr/bin/env bash
# Idempotent topic provisioner. Re-runs are safe: --if-not-exists.
#
# Usage:
#   scripts/provision-topics.sh
# Env vars:
#   BOOTSTRAP_CONTAINER  Kafka container to exec into (default: kafka-broker-1)
#   BOOTSTRAP            Internal bootstrap address (default: kafka-broker-1:9092)
#
# Topic decisions:
#   - 12 partitions for trade streams: matches Connect HDFS sink tasks.max=12,
#     gives enough parallelism for Streams consumers, yet bounded so per-partition
#     throughput stays sane in the lab.
#   - RF=3 + min.insync.replicas=2: tolerate one broker outage without data loss
#     when producer uses acks=all.
#   - Compacted fx.rates.v1 / counterparties.v1: KTable inputs, snapshot semantics.

set -euo pipefail

BOOTSTRAP_CONTAINER="${BOOTSTRAP_CONTAINER:-kafka-broker-1}"
BOOTSTRAP="${BOOTSTRAP:-kafka-broker-1:9092}"

create() {
    local name="$1" partitions="$2" rf="$3" policy="${4:-delete}"
    # KAFKA_OPTS= clears the broker's javaagent JVM args so this CLI doesn't
    # try to bind a second jmx_exporter on the already-bound port.
    docker exec -e KAFKA_OPTS= "$BOOTSTRAP_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server "$BOOTSTRAP" \
        --create --if-not-exists \
        --topic "$name" \
        --partitions "$partitions" \
        --replication-factor "$rf" \
        --config "cleanup.policy=$policy" \
        --config "min.insync.replicas=2"
    echo "  -> $name (partitions=$partitions rf=$rf cleanup=$policy)"
}

echo "Provisioning topics on $BOOTSTRAP via $BOOTSTRAP_CONTAINER..."

create trades.raw.v1       12 3 delete
create trades.enriched.v1  12 3 delete
create trades.screened.v1  12 3 delete
create alerts.v1            6 3 delete
create audit.v1             6 3 delete
create fx.rates.v1          3 3 compact
create counterparties.v1    6 3 compact
create dlq.hdfs.v1          3 3 delete
create dlq.cdc.counterparty.v1  3 3 delete

echo
echo "Topic list:"
docker exec -e KAFKA_OPTS= "$BOOTSTRAP_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$BOOTSTRAP" --list
