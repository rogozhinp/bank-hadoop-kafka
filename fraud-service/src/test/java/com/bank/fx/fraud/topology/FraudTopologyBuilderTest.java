package com.bank.fx.fraud.topology;

import com.bank.fx.events.Counterparty;
import com.bank.fx.events.EnrichedTrade;
import com.bank.fx.events.FraudAlert;
import com.bank.fx.events.Side;
import com.bank.fx.events.Trade;
import com.bank.fx.fraud.config.FraudProperties;
import com.bank.fx.fraud.config.TopicsProperties;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FraudTopologyBuilderTest {

    private static final String SR_URL = "mock://fraud-test";
    private static final String SCREENED = "trades.screened.v1";
    private static final String ALERTS = "alerts.v1";
    private static final Instant T0 = Instant.parse("2026-05-10T12:00:00Z");
    private static final BigDecimal THRESHOLD = new BigDecimal("10000000");

    private TopologyTestDriver driver;
    private TestInputTopic<Long, EnrichedTrade> trades;
    private TestOutputTopic<Long, FraudAlert> alerts;

    @BeforeEach
    void setUp() {
        var builder = new StreamsBuilder();
        var topics = new TopicsProperties(SCREENED, ALERTS);
        var fraud = new FraudProperties(
                Duration.ofMinutes(5),
                Duration.ofSeconds(30),
                THRESHOLD);
        var serdeConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SR_URL,
                KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, "true");
        FraudTopologyBuilder.build(builder, topics, fraud, serdeConfig);

        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "fraud-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SR_URL);

        driver = new TopologyTestDriver(builder.build(), props);

        var enrichedSerde = new SpecificAvroSerde<EnrichedTrade>();
        enrichedSerde.configure(serdeConfig, false);
        var alertSerde = new SpecificAvroSerde<FraudAlert>();
        alertSerde.configure(serdeConfig, false);

        trades = driver.createInputTopic(SCREENED, new LongSerializer(), enrichedSerde.serializer());
        alerts = driver.createOutputTopic(ALERTS, new LongDeserializer(), alertSerde.deserializer());
    }

    @AfterEach
    void tearDown() {
        if (driver != null) driver.close();
    }

    @Test
    void emits_alert_when_5min_window_volume_exceeds_threshold() {
        trades.pipeInput(1L, enriched("t-1", 1L, "6000000.0000"), T0);
        trades.pipeInput(1L, enriched("t-2", 1L, "5000000.0000"), T0.plus(Duration.ofMinutes(2)));

        // Advance stream-time past windowEnd + grace so suppress() flushes.
        // Sentinel is a different counterparty so it can't push cpty=1's
        // window over the threshold by itself.
        advanceStreamTime(T0.plus(Duration.ofMinutes(10)));

        var forCpty1 = alertsFor(1L);
        assertFalse(forCpty1.isEmpty(), "two trades summing to 11M must trigger at least one alert");
        var alert = forCpty1.get(forCpty1.size() - 1);
        assertEquals(1L, alert.getCounterpartyId());
        assertEquals("t-2", alert.getTradeId(), "lastTradeId is the most recent trade in the window");
        assertEquals("VOLUME_OVER_THRESHOLD", alert.getReason());
        assertTrue(alert.getWindowVolumeUsd().compareTo(THRESHOLD) > 0);
    }

    @Test
    void no_alert_when_window_volume_below_threshold() {
        trades.pipeInput(2L, enriched("t-3", 2L, "1000000.0000"), T0);
        trades.pipeInput(2L, enriched("t-4", 2L, "2000000.0000"), T0.plus(Duration.ofMinutes(2)));

        advanceStreamTime(T0.plus(Duration.ofMinutes(10)));

        assertTrue(alertsFor(2L).isEmpty(), "sum 3M < 10M threshold must not emit");
    }

    @Test
    void suppress_holds_window_until_grace_elapses() {
        trades.pipeInput(3L, enriched("t-5", 3L, "20000000.0000"), T0);
        // No stream-time advance past T0 + 5m + 30s — suppress(untilWindowCloses)
        // must hold every open window in the buffer.
        assertTrue(alerts.isEmpty(),
                "suppress(untilWindowCloses) must NOT emit before stream-time crosses windowEnd + grace");
    }

    private void advanceStreamTime(Instant to) {
        // Streams advances stream-time on input record timestamps, not wall
        // clock. A sentinel record on a different key is the cheapest way to
        // force it without affecting any in-flight window we care about.
        trades.pipeInput(-1L, enriched("sentinel", -1L, "1.0000"), to);
    }

    private List<FraudAlert> alertsFor(long counterpartyId) {
        return alerts.readRecordsToList().stream()
                .map(r -> r.value())
                .filter(v -> v.getCounterpartyId() == counterpartyId)
                .toList();
    }

    private static EnrichedTrade enriched(String tradeId, long cptyId, String valuation) {
        var counterparty = Counterparty.newBuilder()
                .setId(cptyId)
                .setName("cpty-" + cptyId)
                .setCountry("US")
                .setSanctioned(false)
                .setRiskScore(50)
                .setUpdatedAt(T0)
                .build();
        var trade = Trade.newBuilder()
                .setId(tradeId)
                .setCounterpartyId(cptyId)
                .setPair("EUR/USD")
                .setAmount(new BigDecimal("100.0000"))
                .setSide(Side.BUY)
                .setSubmittedAt(T0)
                .build();
        return EnrichedTrade.newBuilder()
                .setTrade(trade)
                .setCounterparty(counterparty)
                .setRate(new BigDecimal("1.10000000"))
                .setValuationUsd(new BigDecimal(valuation))
                .setStaleRate(false)
                .build();
    }
}
