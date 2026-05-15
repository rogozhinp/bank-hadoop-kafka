package com.bank.fx.analytics;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.broadcast;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;

/**
 * SLC-20: aggregates one day of enriched trades per counterparty and writes
 * the result into the SLC-19 ACID table {@code analytics.daily_counterparty_volumes}.
 *
 * <p>Usage (yarn cluster mode):
 * <pre>
 *   spark-submit --master yarn --deploy-mode cluster \
 *     --class com.bank.fx.analytics.DailyVolumesJob \
 *     --packages org.postgresql:postgresql:42.7.4 \
 *     analytics-job-0.1.0-SNAPSHOT.jar --dt 2026-05-10
 * </pre>
 *
 * <p>Topology:
 * <pre>
 *   fx.enriched_trades  (Hive EXTERNAL, partitioned by dt)
 *      └─► filter dt = '<arg>'                    -- partition pruning
 *            └─► groupBy(trade.counterpartyid)
 *                  agg sum(valuationusd), count(*)
 *                    └─► broadcast-join(counterparties from Postgres JDBC)
 *                          └─► INSERT OVERWRITE PARTITION (dt='<arg>')
 *                              into analytics.daily_counterparty_volumes
 * </pre>
 *
 * <p>Why we re-fetch counterparty from Postgres rather than use the denorm-
 * alized {@code enriched_trades.counterparty} STRUCT: that struct snapshots
 * cpty data at trade time. Analytics outputs should reflect the LATEST
 * dimension state (name, country may have been corrected since). The cpty
 * table is small enough (~thousands of rows) for a broadcast hash join to
 * dominate any sort-merge alternative.
 */
public final class DailyVolumesJob {

    private DailyVolumesJob() {}

    public static void main(String[] args) {
        var dt = parseArgs(args);
        var spark = SparkSession.builder()
                .appName("daily-volumes-" + dt)
                .enableHiveSupport()
                .getOrCreate();
        try {
            var enriched = readEnrichedTrades(spark, dt);
            var cpty = readCounterparties(spark);
            var output = computeDailyVolumes(enriched, cpty);
            writePartition(spark, output, dt);
        } finally {
            spark.stop();
        }
    }

    static String parseArgs(String[] args) {
        for (int i = 0; i + 1 < args.length; i++) {
            if ("--dt".equals(args[i])) {
                return args[i + 1];
            }
        }
        throw new IllegalArgumentException("missing required --dt YYYY-MM-DD");
    }

    static Dataset<Row> readEnrichedTrades(SparkSession spark, String dt) {
        // The dt filter on the partition column triggers Hive partition
        // pruning. EXPLAIN should show
        //   PartitionFilters: [isnotnull(dt#X), (dt#X = <arg>)]
        // so only one day's Parquet files are read off HDFS.
        return spark.table("fx.enriched_trades").filter(col("dt").equalTo(dt));
    }

    static Dataset<Row> readCounterparties(SparkSession spark) {
        var url = env("DB_URL", "jdbc:postgresql://host.docker.internal:5432/fx_settle");
        var user = env("DB_USER", "fx");
        var pwd = env("DB_PASSWORD", "fx");
        return spark.read()
                .format("jdbc")
                .option("url", url)
                .option("dbtable", "app.counterparty")
                .option("user", user)
                .option("password", pwd)
                .option("driver", "org.postgresql.Driver")
                .load();
    }

    static Dataset<Row> computeDailyVolumes(Dataset<Row> enriched, Dataset<Row> cpty) {
        var agg = enriched.groupBy(col("trade.counterpartyid").alias("counterpartyid"))
                .agg(
                        count(lit(1)).alias("trade_count"),
                        sum(col("valuationusd")).alias("daily_volume_usd")
                );
        // broadcast() hint -> map-side hash join. Spark ships the small cpty
        // DataFrame to every executor; no shuffle of the (potentially large)
        // aggregated stream.
        var joined = agg.join(
                broadcast(cpty),
                agg.col("counterpartyid").equalTo(cpty.col("id")),
                "left"
        );
        return joined.select(
                agg.col("counterpartyid"),
                cpty.col("name").alias("counterparty_name"),
                cpty.col("country"),
                agg.col("trade_count"),
                agg.col("daily_volume_usd"),
                current_timestamp().alias("last_updated")
        );
    }

    static void writePartition(SparkSession spark, Dataset<Row> output, String dt) {
        // INSERT OVERWRITE PARTITION (dt='...') replaces a single day
        // atomically. For the SLC-19 ACID table this rewrites the bucket
        // delta files for that partition; the compactor (if enabled in
        // hive-site.xml) will fold them later.
        spark.conf().set("hive.exec.dynamic.partition.mode", "nonstrict");
        output.createOrReplaceTempView("staged_volumes");
        spark.sql(
                "INSERT OVERWRITE TABLE analytics.daily_counterparty_volumes "
                        + "PARTITION (dt = '" + dt + "') "
                        + "SELECT counterpartyid, counterparty_name, country, "
                        + "       trade_count, daily_volume_usd, last_updated "
                        + "FROM staged_volumes"
        );
    }

    private static String env(String key, String dflt) {
        var v = System.getenv(key);
        return v == null ? dflt : v;
    }
}
