package com.bank.fx.analytics;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DailyVolumesJobTest {

    private SparkSession spark;

    @BeforeAll
    void initSpark() {
        spark = SparkSession.builder()
                .appName("daily-volumes-test")
                .master("local[2]")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
    }

    @AfterAll
    void stopSpark() {
        if (spark != null) spark.stop();
    }

    @Test
    void parseArgs_extracts_dt_value() {
        assertEquals("2026-05-10", DailyVolumesJob.parseArgs(new String[] {"--dt", "2026-05-10"}));
        assertEquals("2026-01-01",
                DailyVolumesJob.parseArgs(new String[] {"--other", "x", "--dt", "2026-01-01"}));
    }

    @Test
    void parseArgs_throws_when_dt_missing() {
        assertThrows(IllegalArgumentException.class,
                () -> DailyVolumesJob.parseArgs(new String[0]));
        assertThrows(IllegalArgumentException.class,
                () -> DailyVolumesJob.parseArgs(new String[] {"--dt"}));
    }

    @Test
    void aggregates_per_counterparty_and_left_joins_cpty_dimension() {
        var enriched = enrichedDataset(List.of(
                enrichedRow("t-1", 1L, "EUR/USD", "100.0000", "110.0000"),
                enrichedRow("t-2", 1L, "GBP/USD", "200.0000", "250.0000"),
                enrichedRow("t-3", 2L, "USD/JPY", "50.0000",  "50.0000")
        ));
        var cpty = cptyDataset(List.of(
                cptyRow(1L, "ACME", "US"),
                cptyRow(2L, "BETA", "GB")
        ));

        var rows = DailyVolumesJob.computeDailyVolumes(enriched, cpty)
                .collectAsList();
        var byCpty = rows.stream().collect(java.util.stream.Collectors.toMap(
                r -> r.getLong(r.fieldIndex("counterpartyid")),
                r -> r));

        assertEquals(2, rows.size());

        var c1 = byCpty.get(1L);
        assertEquals("ACME", c1.getString(c1.fieldIndex("counterparty_name")));
        assertEquals("US", c1.getString(c1.fieldIndex("country")));
        assertEquals(2L, c1.getLong(c1.fieldIndex("trade_count")));
        assertEquals(0,
                new BigDecimal("360.0000").compareTo(c1.getDecimal(c1.fieldIndex("daily_volume_usd"))));

        var c2 = byCpty.get(2L);
        assertEquals("BETA", c2.getString(c2.fieldIndex("counterparty_name")));
        assertEquals(1L, c2.getLong(c2.fieldIndex("trade_count")));
        assertEquals(0,
                new BigDecimal("50.0000").compareTo(c2.getDecimal(c2.fieldIndex("daily_volume_usd"))));
    }

    @Test
    void left_join_keeps_counterparty_with_no_dimension_match() {
        var enriched = enrichedDataset(List.of(
                enrichedRow("t-x", 999L, "EUR/USD", "10.0000", "11.0000")
        ));
        var cpty = cptyDataset(List.of()); // empty -> simulates a brand-new cpty

        var rows = DailyVolumesJob.computeDailyVolumes(enriched, cpty)
                .collectAsList();
        assertEquals(1, rows.size());
        var r = rows.get(0);
        assertEquals(999L, r.getLong(r.fieldIndex("counterpartyid")));
        assertTrue(r.isNullAt(r.fieldIndex("counterparty_name")),
                "left-join must keep the row even when the cpty dimension has no entry");
    }

    @Test
    void uses_broadcast_hint_in_physical_plan() {
        var enriched = enrichedDataset(List.of(
                enrichedRow("t-1", 1L, "EUR/USD", "1.0000", "1.0000")
        ));
        var cpty = cptyDataset(List.of(cptyRow(1L, "X", "US")));

        var planString = DailyVolumesJob.computeDailyVolumes(enriched, cpty)
                .queryExecution()
                .executedPlan()
                .toString();
        assertTrue(planString.contains("BroadcastHashJoin")
                        || planString.contains("BroadcastNestedLoopJoin")
                        || planString.contains("Broadcast"),
                "broadcast() hint must produce a broadcast join in the physical plan; got:\n" + planString);
    }

    // ---------------------------------------------------------------- helpers

    private Dataset<Row> enrichedDataset(List<Row> rows) {
        return spark.createDataFrame(rows, ENRICHED_SCHEMA);
    }

    private Dataset<Row> cptyDataset(List<Row> rows) {
        return spark.createDataFrame(rows, CPTY_SCHEMA);
    }

    private static Row enrichedRow(String tradeId, long cptyId, String pair,
                                   String amount, String valuationUsd) {
        Row trade = RowFactory.create(
                tradeId,
                cptyId,
                pair,
                new BigDecimal(amount),
                "BUY",
                Timestamp.valueOf("2026-05-10 12:00:00"));
        return RowFactory.create(trade,
                new BigDecimal("1.10000000"),
                new BigDecimal(valuationUsd),
                false);
    }

    private static Row cptyRow(long id, String name, String country) {
        return RowFactory.create(id, name, country);
    }

    private static final StructType TRADE_STRUCT = new StructType()
            .add("id", DataTypes.StringType, false)
            .add("counterpartyid", DataTypes.LongType, false)
            .add("pair", DataTypes.StringType, false)
            .add("amount", DataTypes.createDecimalType(18, 4), false)
            .add("side", DataTypes.StringType, false)
            .add("submittedat", DataTypes.TimestampType, false);

    private static final StructType ENRICHED_SCHEMA = new StructType()
            .add("trade", TRADE_STRUCT, false)
            .add("rate", DataTypes.createDecimalType(18, 8), false)
            .add("valuationusd", DataTypes.createDecimalType(20, 4), false)
            .add("stalerate", DataTypes.BooleanType, false);

    private static final StructType CPTY_SCHEMA = new StructType()
            .add("id", DataTypes.LongType, false)
            .add("name", DataTypes.StringType, false)
            .add("country", DataTypes.StringType, false);
}
