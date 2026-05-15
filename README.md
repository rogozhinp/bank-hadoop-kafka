# FX Settlement Pipeline — Distributed System with Kafka and Hadoop

A learning-scale, end-to-end FX trade settlement and analytics platform built
on the Kafka + Hadoop ecosystems. The repository is the working artifact of
a slice-by-slice build covering ingestion, exactly-once streaming, long-term
archival, batch analytics, hot-path lookup, multi-cluster DR, and observability.

The pipeline is intentionally distributed across every dimension that matters
in practice:

- **Replicated storage**: 3-broker Kafka KRaft cluster (RF=3, `min.insync.replicas=2`),
  HDFS NameNode + 2 DataNodes (RF=2), HBase + ZooKeeper.
- **Replicated compute**: Kafka Connect distributed mode (2 workers), Kafka
  Streams instances scale horizontally, YARN ResourceManager + 2 NodeManagers
  for batch.
- **Replicated *cluster***: a separate 3-broker DR Kafka cluster fed by
  MirrorMaker 2 (one-way `primary → dr`, identity replication policy).

Every service is exposed as Prometheus scrape targets via JMX exporter
javaagents and Spring Boot Actuator endpoints; six Grafana dashboards under
`grafana/dashboards/` visualise the cluster live.

---

## Architecture at a glance

```
                  ┌─────────────────────────────────────────────────────────────────────────────────┐
                  │                                  PRIMARY CLUSTER                                │
                  │                                                                                 │
   REST          ┌┴──────────────┐   chained tx    ┌──────────────────────────────┐                 │
   POST /trades  │ trade-service │ ──────────────► │ Postgres (app.trade, ...)    │                 │
   ──────────────►   (8081)      │                 └──────────────────────────────┘                 │
                  │   HBase cache │ ──┐                                                              │
                  └───────────────┘   │  point Get on salted row key                                │
                                      ▼                                                              │
                  ┌────────────────────────────┐         ┌────────────────────────┐                  │
                  │ HBase  fx:counterparty_*   │ ◄─CDC── │ Debezium PG source     │                  │
                  │  cf:profile  cf:audit      │         │ (counterparties.v1)    │                  │
                  └────────────────────────────┘         └────────────────────────┘                  │
                                                                                                     │
   trades.raw.v1  ── Kafka idempotent + transactional Avro producer                                 │
       │                                                                                            │
       ▼                                                                                            │
   ┌─────────────────────────┐   GlobalKTable(counterparties.v1) +                                   │
   │ enrichment-service      │   KTable(fx.rates.v1)                                                 │
   │ (Streams, EOS v2)       │   compute valuationUsd, staleRate                                     │
   └───────────┬─────────────┘                                                                       │
               │ trades.enriched.v1                                                                  │
               ▼                                                                                     │
   ┌─────────────────────────┐    consume-process-produce                                            │
   │ sanctions-service       │    (read_committed +                                                  │
   │ (Spring Kafka, EOS v2)  │     sendOffsetsToTransaction)                                         │
   └───────────┬─────────────┘                                                                       │
               │ trades.screened.v1 / audit.v1                                                       │
               ▼                                                                                     │
   ┌─────────────────────────┐    SlidingWindows(5m, grace 30s)                                      │
   │ fraud-service           │    + suppress(untilWindowCloses)                                      │
   │ (Streams, EOS v2)       │    threshold = $10M                                                   │
   └───────────┬─────────────┘                                                                       │
               │ alerts.v1                                                                           │
               │                                                                                     │
   trades.raw.v1, trades.enriched.v1, alerts.v1                                                      │
               │                                                                                     │
               ▼   Hdfs3SinkConnector (ParquetFormat, TimeBasedPartitioner)                          │
   ┌──────────────────────────────────────────────────────────────────┐                              │
   │ HDFS: /fx/raw/<topic>/dt=YYYY-MM-dd/hour=HH/*.parquet            │                              │
   └──────┬──────────────────────────────────────┬─────────────────────┘                             │
          │                                      │                                                   │
          ▼ Hive EXTERNAL                        ▼ Spark on YARN                                     │
   ┌─────────────────────┐                  ┌────────────────────────────┐                           │
   │ fx.raw_trades       │  broadcast cpty  │ DailyVolumesJob            │                           │
   │ fx.enriched_trades  │ ◄──────────────  │ (broadcast join, INSERT    │                           │
   │ fx.alerts           │                  │  OVERWRITE PARTITION)      │                           │
   └─────────────────────┘                  └──────────────┬─────────────┘                           │
                                                           ▼                                          │
                                              ┌─────────────────────────────────────────┐             │
                                              │ analytics.daily_counterparty_volumes    │             │
                                              │ (Hive managed ACID, ORC + 8 buckets)    │             │
                                              └─────────────────────────────────────────┘             │
                  │                                                                                  │
                  └─────────────  MirrorMaker 2 worker  ─────┐                                       │
                                  (primary → dr, Identity)   │                                       │
                                                             │                                       │
                  ┌─────────────────────────────────────────────────────────────────────────────────┘
                  │                                  DR CLUSTER
                  │   kafka-dr-broker-1/2/3
                  │   trades.raw.v1, alerts.v1, counterparties.v1 (mirrored)
                  └─────────────────────────────────────────────────────────────────────────────────
```

---

## Tech stack

| Layer | Tech |
|---|---|
| Language / runtime | Java 21, Gradle 8 (Kotlin DSL) |
| App framework | Spring Boot 3.4, Spring Kafka, Kafka Streams 3.8 |
| Messaging | Kafka 3.7 (KRaft mode, no ZooKeeper for the data plane) |
| Schema | Avro 1.11 + Confluent Schema Registry (BACKWARD compatibility) |
| Connect | Kafka Connect distributed, Debezium PostgreSQL 2.7, HDFS3 sink 1.1 |
| OLTP store | PostgreSQL 17 (on host), Liquibase migrations |
| Cold store | HDFS 3.3 (NameNode + 2 DataNodes), Parquet + Snappy |
| Hot lookup | HBase 2.5 + external ZooKeeper |
| Batch SQL | Hive 3.1 (Metastore + HiveServer2), ORC + ACID buckets for analytics outputs |
| Batch compute | Spark 3.5 on YARN |
| DR | MirrorMaker 2 (Source, Checkpoint, Heartbeat connectors) |
| Observability | Prometheus (dedicated FX instance), Grafana, JMX Exporter javaagent, Micrometer |
| CI | Jenkins (Phase-0 multibranch pipeline), JaCoCo coverage gate (≥80%) |
| Local infra | Docker Compose (multi-file), Gitea + Jenkins on host |

---

## Modules

```
shared/              Avro schemas + generated Java records (Trade, Counterparty,
                     FxRate, EnrichedTrade, FraudAlert) consumed by every service.
trade-service/       REST API + chained Postgres-Kafka transaction +
                     HBase counterparty lookup (cache-aside, async backfill).
enrichment-service/  Kafka Streams. GlobalKTable broadcast join with counterparties,
                     KTable join with fx.rates. EOS v2.
sanctions-service/   Spring Kafka consume-process-produce (read_committed +
                     sendOffsetsToTransaction). Routes to screened/audit topic.
fraud-service/       Kafka Streams. SlidingWindows(5m, grace 30s) + suppress.
analytics-job/       Spark batch job (plain Java JAR for spark-submit, not Spring
                     Boot). Reads Hive table, writes ACID partition.
```

Each service ships with its own JaCoCo coverage gate (`./gradlew :<svc>:check`).

---

## Infrastructure

```
docker-compose.yml                  Kafka brokers (3 KRaft, RF=3), Schema Registry,
                                    Kafka Connect (2 workers), Kafka UI, ZooKeeper-
                                    for-HBase, FX Prometheus.
docker-compose.hadoop.yml           HDFS NameNode + 2 DataNodes, YARN RM + 2 NMs,
                                    Hive Metastore + HiveServer2, HBase Master + RS,
                                    Spark client. Mounts ./hadoop-conf as the
                                    Hadoop configuration directory.
docker-compose.dr.yml               DR Kafka cluster (3 KRaft brokers, distinct
                                    CLUSTER_ID) + mm2-worker container running
                                    /opt/kafka/bin/connect-mirror-maker.sh against
                                    connect/mm2.properties.
observability/
  docker-compose.observability.yml  Dedicated `prometheus-fx` on host :9094.
  prometheus/prometheus.yml         Scrape jobs for Spring services, brokers,
                                    Connect, Schema Registry, NameNode, DataNodes.
  jmx-exporter/*.yml                Per-component JMX → Prometheus rules.
grafana/dashboards/                 Six dashboards under folder "FX Settlement
                                    Pipeline": Spring Services, Kafka Brokers,
                                    Topics + Lag, Streams, Connect, HDFS.
hadoop-conf/                        Hadoop config (defaults + project overrides).
connect/                            Debezium PG source + HDFS3 sink + MM2 configs.
hive/                               EXTERNAL Parquet tables + managed ACID table.
hbase/                              counterparty_profile schema (CF design,
                                    pre-split, salted row key).
schemas/                            Avro schemas (Trade, Counterparty, FxRate,
                                    EnrichedTrade, FraudAlert).
scripts/                            Bootstrap + idempotent operational scripts
                                    (provision-topics, hdfs-bootstrap,
                                    hbase-bootstrap, hive-bootstrap, register-*,
                                    grafana-import, observability-bootstrap,
                                    spark-submit-daily-volumes).
```

---

## Quick start

```bash
# 1. One-time per clone: pull jmx_prometheus_javaagent.jar into observability/.
./scripts/observability-bootstrap.sh

# 2. Bring up Kafka + Connect + Schema Registry + Prometheus.
docker compose -f docker-compose.yml \
               -f observability/docker-compose.observability.yml up -d \
               kafka-broker-1 kafka-broker-2 kafka-broker-3 schema-registry \
               kafka-connect-1 kafka-connect-2 kafka-ui prometheus-fx

# 3. Bring up Hadoop (HDFS + YARN + Hive + HBase).
docker compose -f docker-compose.yml -f docker-compose.hadoop.yml up -d \
               namenode datanode-1 datanode-2 \
               resourcemanager nodemanager-1 nodemanager-2 \
               hive-metastore hive-server2 \
               zookeeper-hbase hbase-master hbase-regionserver

# 4. Bring up the DR cluster + MM2 worker.
docker compose -f docker-compose.yml -f docker-compose.dr.yml up -d \
               kafka-dr-broker-1 kafka-dr-broker-2 kafka-dr-broker-3 mm2-worker

# 5. Provision Kafka topics, HDFS dirs, Hive tables, HBase schema.
./scripts/provision-topics.sh
./scripts/hdfs-bootstrap.sh
DDL_FILE=hive/external-tables.hql ./scripts/hive-bootstrap.sh
DDL_FILE=hive/managed-tables.hql  ./scripts/hive-bootstrap.sh
./scripts/hbase-bootstrap.sh

# 6. Register Connect connectors.
./scripts/register-debezium-counterparty.sh
./scripts/register-hdfs-sink.sh

# 7. Import Grafana dashboards (idempotent).
./scripts/grafana-import.sh

# 8. Start the Spring services on the host.
./gradlew :trade-service:bootRun           # http://localhost:8081
SERVER_PORT=8090 ./gradlew :enrichment-service:bootRun
SERVER_PORT=8091 ./gradlew :fraud-service:bootRun

# 9. Run the Spark batch job once a day's traffic has landed.
./scripts/spark-submit-daily-volumes.sh 2026-05-10
```

URLs:

| Service | URL |
|---|---|
| Kafka UI | http://localhost:8086 |
| Schema Registry | http://localhost:8085 |
| Connect REST | http://localhost:8083 |
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| HBase Master UI | http://localhost:16010 |
| Spark History | http://localhost:18080 |
| FX Prometheus | http://localhost:9094 |
| Grafana (host install) | http://localhost:3001 → folder "FX Settlement Pipeline" |

---

## Data flow

1. **Ingestion** — `POST /api/v1/trades` on `trade-service`. The service does
   an HBase point Get for the counterparty (cache-aside; falls back to
   Postgres + async backfill), persists the trade in `app.trade`, and
   publishes an Avro `Trade` event to `trades.raw.v1` — both in a single
   chained Postgres + Kafka transaction. Idempotent: replays of the same
   `Idempotency-Key` HTTP header return the original 201.

2. **Reference data** — Debezium tails the Postgres WAL via `pgoutput` on
   `app.counterparty`, flattens with SMTs, and writes to the compacted
   `counterparties.v1` topic.

3. **Enrichment** — `enrichment-service` left-joins `trades.raw.v1` with a
   GlobalKTable of `counterparties.v1` (broadcast on every Streams
   instance, no co-partitioning needed) and joins a KTable of
   `fx.rates.v1` (co-partitioned on `pair`). Computes `valuationUsd` and a
   `staleRate` flag, emits to `trades.enriched.v1`. Re-keys back to
   `counterpartyId` so downstream `groupByKey()` keeps trades grouped per
   counterparty.

4. **Sanctions screening** — `sanctions-service` consumes `trades.enriched.v1`
   with `isolation.level=read_committed`, and in a single consume-process-
   produce transaction (`sendOffsetsToTransaction`) writes to either
   `audit.v1` (sanctioned) or `trades.screened.v1` (clean).

5. **Fraud detection** — `fraud-service` aggregates `trades.screened.v1` over
   `SlidingWindows(5m, grace=30s)`, suppresses until each window closes,
   filters by USD volume > $10M, emits one `FraudAlert` per closed window
   to `alerts.v1`.

6. **Cold archive** — HDFS3 sink connector writes `trades.raw.v1`,
   `trades.enriched.v1`, `alerts.v1` to HDFS as Parquet, partitioned by
   `dt=YYYY-MM-dd/hour=HH`. Bad records routed to `dlq.hdfs.v1`.

7. **Batch SQL** — Hive `EXTERNAL` tables over the HDFS Parquet directory
   (`MSCK REPAIR` registers new partitions). `enriched_trades` uses
   `STRUCT<>` columns for the nested trade + counterparty records.

8. **Daily aggregation** — Spark `DailyVolumesJob` reads `enriched_trades`
   for the target `dt`, broadcast-joins fresh `app.counterparty` from
   Postgres JDBC, sums valuation per counterparty, and writes
   `INSERT OVERWRITE PARTITION (dt=...)` into the Hive ACID managed table
   `analytics.daily_counterparty_volumes` (ORC + 8 buckets on
   `counterpartyid`).

9. **DR** — MirrorMaker 2 mirrors `trades.raw.v1`, `alerts.v1`,
   `counterparties.v1` from primary → DR using `IdentityReplicationPolicy`
   (DR topics keep their original names so a consumer can fail over by
   swapping `bootstrap.servers`). Checkpoint connector translates consumer
   group offsets.

---

## Exactly-once semantics

| Boundary | Mechanism |
|---|---|
| trade-service → Kafka | Idempotent producer + transactional.id + chained Postgres-Kafka transaction (`ChainedKafkaTransactionManager`) |
| enrichment / fraud Streams | `processing.guarantee=exactly_once_v2` |
| sanctions-service | `isolation.level=read_committed` consumer + transactional producer + `sendOffsetsToTransaction` per poll batch (EOSMode.V2) |
| HDFS sink | Connector offsets committed only after the Parquet file is closed; on retry only the open partial file is rewound |

The chain isn't full distributed-XA exactly-once, but every Kafka↔Kafka
hop is. The Postgres-Kafka boundary at the trade-service is best-effort
1.5PC (chained tx) — production-grade EOS would use the outbox pattern
+ Debezium; documented in `TradeService.submit`.

---

## Observability

JMX exporter javaagent is attached to every Java daemon (Kafka brokers
7071–7073, Schema Registry 7074, Connect 7075–7076, NameNode 7077,
DataNodes 7078–7079). Spring services expose
`management/prometheus` actuator endpoints (HTTP requests, JVM, GC,
Spring Kafka micrometer bindings).

A dedicated `prometheus-fx` container (on host `:9094`) scrapes all of
the above; the host Prometheus on `:9090` is untouched so other projects
on the same machine are unaffected.

Six Grafana dashboards under folder "FX Settlement Pipeline":

| Dashboard | Coverage |
|---|---|
| FX — Kafka Brokers | bytes in/out, URP, active controller, request handler idle, p99 latency |
| FX — Kafka Topics + Lag | per-topic throughput, consumer-group lag (Spring micrometer) |
| FX — Kafka Streams | process rate, p95, late record drop, state store size, suppress |
| FX — Kafka Connect | worker counters, source poll, sink put, errors, DLQ |
| FX — HDFS | capacity used %, file count, missing / under-replicated blocks |
| FX — Spring Services | HTTP, JVM, GC, Kafka producer/consumer rate (per-app filter) |

Bring it up via `./scripts/grafana-import.sh` (idempotent — re-run after
editing any JSON in `grafana/dashboards/`).

---

## Repository layout

```
.
├── README.md                       (this file)
├── settings.gradle.kts             Multi-module Gradle build
├── build.gradle.kts                Toolchain (Java 21) + JaCoCo
├── Jenkinsfile                     Phase-0 multibranch pipeline + coverage gate
├── docker-compose.yml              Kafka data plane
├── docker-compose.hadoop.yml       Hadoop data plane
├── docker-compose.dr.yml           DR cluster + MM2 worker
├── shared/                         Avro contracts
├── trade-service/                  REST + chained tx + HBase lookup
├── enrichment-service/             Streams: GlobalKTable + KTable joins
├── sanctions-service/              Spring Kafka consume-process-produce
├── fraud-service/                  Streams: sliding window + suppression
├── analytics-job/                  Spark batch job
├── schemas/                        Avro schemas
├── hadoop-conf/                    Hadoop config (defaults + overrides)
├── hbase/                          HBase shell DDL
├── hive/                           HQL: external + managed tables
├── connect/                        Connector configs (Debezium, HDFS3, MM2)
├── grafana/                        Dashboard JSON
├── observability/                  Prometheus + JMX exporter configs
└── scripts/                        Bootstrap + register + submit scripts
```
