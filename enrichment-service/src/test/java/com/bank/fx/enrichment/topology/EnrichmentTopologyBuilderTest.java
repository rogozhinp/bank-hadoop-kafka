package com.bank.fx.enrichment.topology;

import com.bank.fx.enrichment.config.TopicsProperties;
import com.bank.fx.events.EnrichedTrade;
import com.bank.fx.events.FxRate;
import com.bank.fx.events.Side;
import com.bank.fx.events.Trade;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.LongSerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EnrichmentTopologyBuilderTest {

    private static final String SR_URL = "mock://enrichment-test";
    private static final String RAW = "trades.raw.v1";
    private static final String CPTY = "counterparties.v1";
    private static final String FX = "fx.rates.v1";
    private static final String OUT = "trades.enriched.v1";
    private static final Instant NOW = Instant.parse("2026-05-10T12:00:00Z");

    private TopologyTestDriver driver;
    private TestInputTopic<Long, Trade> tradesIn;
    private TestInputTopic<Long, GenericRecord> cptyIn;
    private TestInputTopic<String, FxRate> fxIn;
    private TestOutputTopic<Long, EnrichedTrade> enrichedOut;

    private final Map<String, String> serdeConfig = Map.of(
            AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SR_URL,
            KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, "true");

    @BeforeEach
    void setUp() {
        var builder = new StreamsBuilder();
        var topics = new TopicsProperties(RAW, CPTY, FX, OUT);
        EnrichmentTopologyBuilder.build(builder, topics, serdeConfig,
                Clock.fixed(NOW, ZoneOffset.UTC));

        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "enrichment-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SR_URL);

        driver = new TopologyTestDriver(builder.build(), props);

        var tradeSerde = new SpecificAvroSerde<Trade>();
        tradeSerde.configure(serdeConfig, false);
        var fxSerde = new SpecificAvroSerde<FxRate>();
        fxSerde.configure(serdeConfig, false);
        var enrichedSerde = new SpecificAvroSerde<EnrichedTrade>();
        enrichedSerde.configure(serdeConfig, false);
        var cptySerde = new GenericAvroSerde();
        cptySerde.configure(serdeConfig, false);

        tradesIn = driver.createInputTopic(RAW, new LongSerializer(), tradeSerde.serializer());
        cptyIn = driver.createInputTopic(CPTY, new LongSerializer(), cptySerde.serializer());
        fxIn = driver.createInputTopic(FX, new StringSerializer(), fxSerde.serializer());
        enrichedOut = driver.createOutputTopic(OUT, new org.apache.kafka.common.serialization.LongDeserializer(),
                enrichedSerde.deserializer());
    }

    @AfterEach
    void tearDown() {
        if (driver != null) driver.close();
    }

    @Test
    void enriches_trade_when_counterparty_and_fresh_rate_are_present() {
        cptyIn.pipeInput(1L, counterparty(1L, "ACME", "US", false, 70, NOW.minusSeconds(60)));
        fxIn.pipeInput("EUR/USD", fxRate("EUR/USD", "1.10000000",
                NOW.minusSeconds(30), NOW.plusSeconds(300)));

        tradesIn.pipeInput(1L, trade("t-1", 1L, "EUR/USD", "100.0000", Side.BUY));

        var record = enrichedOut.readRecord();
        assertEquals(1L, record.key());
        var et = record.value();
        assertEquals("EUR/USD", et.getTrade().getPair());
        assertEquals(1L, et.getCounterparty().getId());
        assertEquals(new BigDecimal("1.10000000"), et.getRate());
        assertEquals(new BigDecimal("110.0000"), et.getValuationUsd());
        assertFalse(et.getStaleRate(), "rate is in-window, must not be flagged stale");
    }

    @Test
    void flags_stale_when_rate_validTo_is_in_the_past() {
        cptyIn.pipeInput(2L, counterparty(2L, "BETA", "GB", false, 50, NOW.minusSeconds(120)));
        fxIn.pipeInput("GBP/USD", fxRate("GBP/USD", "1.25000000",
                NOW.minusSeconds(3600), NOW.minusSeconds(60)));

        tradesIn.pipeInput(2L, trade("t-2", 2L, "GBP/USD", "200.0000", Side.SELL));

        var record = enrichedOut.readRecord();
        var et = record.value();
        assertEquals(new BigDecimal("250.0000"), et.getValuationUsd());
        assertTrue(et.getStaleRate(), "rate.validTo < clock.now must flag staleRate=true");
    }

    @Test
    void drops_trade_when_counterparty_is_unknown() {
        // No cpty for id=99. Seed a rate so the second join wouldn't be the
        // reason for absence.
        fxIn.pipeInput("USD/JPY", fxRate("USD/JPY", "150.00000000",
                NOW.minusSeconds(30), NOW.plusSeconds(300)));

        tradesIn.pipeInput(99L, trade("t-3", 99L, "USD/JPY", "10.0000", Side.BUY));

        assertTrue(enrichedOut.isEmpty(), "trades for unknown counterparty must not be emitted");
    }

    private static Trade trade(String id, long cptyId, String pair, String amount, Side side) {
        return Trade.newBuilder()
                .setId(id)
                .setCounterpartyId(cptyId)
                .setPair(pair)
                .setAmount(new BigDecimal(amount))
                .setSide(side)
                .setSubmittedAt(NOW)
                .build();
    }

    private static FxRate fxRate(String pair, String rate, Instant from, Instant to) {
        return FxRate.newBuilder()
                .setPair(pair)
                .setRate(new BigDecimal(rate))
                .setValidFrom(from)
                .setValidTo(to)
                .build();
    }

    private static GenericRecord counterparty(long id, String name, String country,
                                              boolean sanctioned, int riskScore, Instant updatedAt) {
        // GenericData (unlike SpecificData) has no Conversion bound for
        // timestamp-millis, so the writer expects raw epoch-millis Long.
        var record = new GenericData.Record(com.bank.fx.events.Counterparty.getClassSchema());
        record.put("id", id);
        record.put("name", name);
        record.put("country", country);
        record.put("sanctioned", sanctioned);
        record.put("riskScore", riskScore);
        record.put("updatedAt", updatedAt.toEpochMilli());
        return record;
    }
}
