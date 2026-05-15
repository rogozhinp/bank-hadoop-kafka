-- SLC-18: external Hive tables over the HDFS Parquet output of the
-- Connect HDFS3 sink (SLC-17). EXTERNAL keeps the data lifecycle decoupled
-- from the table -- DROP TABLE never deletes /fx/raw/* files.
--
-- Partition layout matches scripts/register-hdfs-sink.sh:
--   /fx/raw/<topic>/dt=YYYY-MM-dd/hour=HH/<topic>+<part>+<offset>.parquet
--
-- After this script defines the tables, MSCK REPAIR scans the LOCATION
-- directory for hour partitions and registers them in the metastore.
-- Idempotent: re-runs only ADD missing partitions, doesn't drop existing
-- ones.

CREATE DATABASE IF NOT EXISTS fx
COMMENT 'Cold archive over Kafka topics (SLC-17 sink, SLC-18 tables)';

USE fx;

-- trades.raw.v1: flat Trade record (Avro) -> Parquet
DROP TABLE IF EXISTS raw_trades;
CREATE EXTERNAL TABLE raw_trades (
    id              STRING,
    counterpartyid  BIGINT,
    pair            STRING,
    amount          DECIMAL(18, 4),
    side            STRING,
    submittedat     TIMESTAMP
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/fx/raw/trades.raw.v1/';

MSCK REPAIR TABLE raw_trades;

-- trades.enriched.v1: nested EnrichedTrade -> STRUCT<>
DROP TABLE IF EXISTS enriched_trades;
CREATE EXTERNAL TABLE enriched_trades (
    trade          STRUCT<
                       id              : STRING,
                       counterpartyid  : BIGINT,
                       pair            : STRING,
                       amount          : DECIMAL(18, 4),
                       side            : STRING,
                       submittedat     : TIMESTAMP
                   >,
    counterparty   STRUCT<
                       id          : BIGINT,
                       name        : STRING,
                       country     : STRING,
                       sanctioned  : BOOLEAN,
                       riskscore   : INT,
                       updatedat   : TIMESTAMP
                   >,
    rate            DECIMAL(18, 8),
    valuationusd    DECIMAL(20, 4),
    stalerate       BOOLEAN
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/fx/raw/trades.enriched.v1/';

MSCK REPAIR TABLE enriched_trades;

-- alerts.v1: FraudAlert -> Parquet
DROP TABLE IF EXISTS alerts;
CREATE EXTERNAL TABLE alerts (
    tradeid          STRING,
    counterpartyid   BIGINT,
    windowstart      TIMESTAMP,
    windowend        TIMESTAMP,
    windowvolumeusd  DECIMAL(20, 4),
    reason           STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/fx/raw/alerts.v1/';

MSCK REPAIR TABLE alerts;

-- Quick verification: list registered partitions per table.
SHOW PARTITIONS raw_trades;
SHOW PARTITIONS enriched_trades;
SHOW PARTITIONS alerts;
