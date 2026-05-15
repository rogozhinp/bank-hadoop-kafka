package com.bank.fx.enrichment.topology;

import com.bank.fx.enrichment.config.TopicsProperties;
import com.bank.fx.events.Counterparty;
import com.bank.fx.events.EnrichedTrade;
import com.bank.fx.events.FxRate;
import com.bank.fx.events.Trade;
import io.confluent.kafka.streams.serdes.avro.GenericAvroSerde;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Clock;
import java.util.Map;

public final class EnrichmentTopologyBuilder {

    private EnrichmentTopologyBuilder() {}

    public static KStream<Long, EnrichedTrade> build(StreamsBuilder builder,
                                                     TopicsProperties topics,
                                                     Map<String, ?> serdeConfig,
                                                     Clock clock) {
        var tradeSerde = new SpecificAvroSerde<Trade>();
        tradeSerde.configure(serdeConfig, false);
        var fxRateSerde = new SpecificAvroSerde<FxRate>();
        fxRateSerde.configure(serdeConfig, false);
        var enrichedSerde = new SpecificAvroSerde<EnrichedTrade>();
        enrichedSerde.configure(serdeConfig, false);
        // counterparties.v1 is produced by Debezium (SLC-13). The wire schema
        // is auto-registered by the connector, so its record name does NOT match
        // com.bank.fx.events.Counterparty — SpecificAvroSerde can't bind it to
        // a class. GenericAvroSerde tolerates any record name; field names are
        // aligned via the rename SMT in the connector config.
        var counterpartyValueSerde = new GenericAvroSerde();
        counterpartyValueSerde.configure(serdeConfig, false);

        KStream<Long, Trade> rawTrades = builder.stream(
                topics.rawTrades(),
                Consumed.with(Serdes.Long(), tradeSerde));

        GlobalKTable<Long, GenericRecord> counterparties = builder.globalTable(
                topics.counterparties(),
                Consumed.with(Serdes.Long(), counterpartyValueSerde));

        KTable<String, FxRate> fxRates = builder.table(
                topics.fxRates(),
                Consumed.with(Serdes.String(), fxRateSerde));

        // Phase 1: enrich with counterparty (GlobalKTable join — no co-partition
        // needed, broadcast on every Streams instance). Drop trades whose
        // counterparty hasn't propagated yet.
        KStream<Long, EnrichedTrade> withCpty = rawTrades.leftJoin(
                counterparties,
                (key, trade) -> trade.getCounterpartyId(),
                EnrichmentTopologyBuilder::partial
        ).filter((k, v) -> v != null);

        // Phase 2: re-key to pair for the FX KTable join (triggers a repartition
        // topic — value uses the same EnrichedTrade serde for uniformity), then
        // restore the counterparty key on the output side so downstream
        // groupByKey() (e.g. fraud detector) keeps trades per counterparty.
        KStream<String, EnrichedTrade> joined = withCpty
                .selectKey((k, v) -> v.getTrade().getPair())
                .join(
                        fxRates,
                        (et, rate) -> applyRate(et, rate, clock),
                        Joined.with(Serdes.String(), enrichedSerde, fxRateSerde));

        KStream<Long, EnrichedTrade> output = joined
                .selectKey((k, v) -> v.getTrade().getCounterpartyId());

        output.to(topics.enrichedTrades(), Produced.with(Serdes.Long(), enrichedSerde));

        return output;
    }

    static EnrichedTrade partial(Trade trade, GenericRecord cptyRecord) {
        if (cptyRecord == null) return null;
        Counterparty cpty = Counterparty.newBuilder()
                .setId(((Number) cptyRecord.get("id")).longValue())
                .setName(String.valueOf(cptyRecord.get("name")))
                .setCountry(String.valueOf(cptyRecord.get("country")))
                .setSanctioned((Boolean) cptyRecord.get("sanctioned"))
                .setRiskScore(((Number) cptyRecord.get("riskScore")).intValue())
                .setUpdatedAt(extractInstant(cptyRecord.get("updatedAt")))
                .build();
        return EnrichedTrade.newBuilder()
                .setTrade(trade)
                .setCounterparty(cpty)
                .setRate(BigDecimal.ZERO.setScale(8))
                .setValuationUsd(BigDecimal.ZERO.setScale(4))
                .setStaleRate(false)
                .build();
    }

    static EnrichedTrade applyRate(EnrichedTrade partial, FxRate rate, Clock clock) {
        BigDecimal valuation = partial.getTrade().getAmount()
                .multiply(rate.getRate())
                .setScale(4, RoundingMode.HALF_UP);
        boolean stale = rate.getValidTo().isBefore(clock.instant());
        return EnrichedTrade.newBuilder(partial)
                .setRate(rate.getRate())
                .setValuationUsd(valuation)
                .setStaleRate(stale)
                .build();
    }

    private static java.time.Instant extractInstant(Object value) {
        // GenericRecord may carry the timestamp as a long (millis) or as Instant
        // depending on the connector's logicalType wiring. Accept both.
        if (value instanceof java.time.Instant i) return i;
        if (value instanceof Number n) return java.time.Instant.ofEpochMilli(n.longValue());
        throw new IllegalArgumentException("unsupported updatedAt type: " + value.getClass());
    }
}
