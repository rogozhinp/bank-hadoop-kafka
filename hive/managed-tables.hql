-- SLC-19: managed ACID table that the SLC-20 Spark job writes to.
--
-- Apply with:
--   DDL_FILE=hive/managed-tables.hql ./scripts/hive-bootstrap.sh
--
-- Prerequisite for ACID to actually function (set in hive-site.xml under
-- ./hadoop-conf/, then restart hive-metastore + hive-server2):
--   hive.support.concurrency               = true
--   hive.txn.manager                       = org.apache.hadoop.hive.ql.lockmgr.DbTxnManager
--   hive.compactor.initiator.on            = true
--   hive.compactor.worker.threads          = 1
--   hive.exec.dynamic.partition.mode       = nonstrict
--   hive.enforce.bucketing                 = true   (Hive 2.x; implicit in 3.x)
-- The DDL itself is valid without these; missing them just means writes
-- won't get full ACID semantics (compaction won't happen, locks won't
-- arbitrate concurrent writers).

CREATE DATABASE IF NOT EXISTS analytics
COMMENT 'Aggregated outputs of Spark/Hive batch jobs (SLC-19 destinations)';

USE analytics;

DROP TABLE IF EXISTS daily_counterparty_volumes;

-- Why these design choices:
-- - PARTITIONED BY (dt): Spark INSERT OVERWRITE PARTITION rebuilds a single
--   day in isolation; queries scoped to a date prune all other partitions.
-- - CLUSTERED BY (counterpartyid) INTO 8 BUCKETS: enables bucketed
--   ACID on Hive 2.x and gives sort-merge bucket joins on Hive 3+ if
--   downstream queries join by counterpartyid. 8 is a power of 2 and
--   small enough that bucket files don't get tiny in the lab dataset.
-- - STORED AS ORC: required for Hive ACID; ORC's stripe stats + bloom
--   filter give cheap predicate pushdown.
-- - TBLPROPERTIES('transactional'='true', 'transactional_properties'='default'):
--   full ACID (insert/update/delete + MERGE INTO). 'default' (vs 'insert_only')
--   matches the spirit of the slice.
-- - orc.bloom.filter.columns=counterpartyid: per-stripe bloom filter
--   so equality lookups by cpty skip irrelevant stripes without
--   reading them.
CREATE TABLE daily_counterparty_volumes (
    counterpartyid     BIGINT,
    counterparty_name  STRING,
    country            STRING,
    trade_count        BIGINT,
    daily_volume_usd   DECIMAL(20, 4),
    last_updated       TIMESTAMP
)
PARTITIONED BY (dt STRING)
CLUSTERED BY (counterpartyid) INTO 8 BUCKETS
STORED AS ORC
TBLPROPERTIES (
    'transactional'                = 'true',
    'transactional_properties'     = 'default',
    'orc.compress'                 = 'ZLIB',
    'orc.create.index'             = 'true',
    'orc.bloom.filter.columns'     = 'counterpartyid',
    'orc.bloom.filter.fpp'         = '0.05'
);

SHOW CREATE TABLE daily_counterparty_volumes;
