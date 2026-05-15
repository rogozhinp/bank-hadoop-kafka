package com.bank.fx.fraud.topology;

import com.bank.fx.events.EnrichedTrade;
import com.bank.fx.events.FraudAlert;
import com.bank.fx.fraud.config.FraudProperties;
import com.bank.fx.fraud.config.TopicsProperties;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.SlidingWindows;
import org.apache.kafka.streams.kstream.Suppressed;
import org.springframework.kafka.support.serializer.JsonSerde;

import java.math.RoundingMode;
import java.time.Instant;
import java.util.Map;

public final class FraudTopologyBuilder {

    private FraudTopologyBuilder() {}

    public static KStream<Long, FraudAlert> build(StreamsBuilder builder,
                                                  TopicsProperties topics,
                                                  FraudProperties fraud,
                                                  Map<String, ?> serdeConfig) {
        var enrichedSerde = new SpecificAvroSerde<EnrichedTrade>();
        enrichedSerde.configure(serdeConfig, false);
        var alertSerde = new SpecificAvroSerde<FraudAlert>();
        alertSerde.configure(serdeConfig, false);
        var aggregateSerde = new JsonSerde<>(WindowAggregate.class);

        KStream<Long, EnrichedTrade> screened = builder.stream(
                topics.screenedTrades(),
                Consumed.with(Serdes.Long(), enrichedSerde));

        // Sliding windows in Kafka Streams are *event-driven*: each record
        // creates two windows ([t-D, t] and [t, t+D]), so the same trade
        // contributes to every overlapping window. Grace defines how late a
        // record can arrive after windowEnd and still update the aggregate;
        // beyond grace it is dropped (Streams metric: late-record-drop-rate).
        var windows = SlidingWindows.ofTimeDifferenceAndGrace(
                fraud.windowSize(), fraud.grace());

        KStream<Long, FraudAlert> alerts = screened
                .groupByKey(Grouped.with(Serdes.Long(), enrichedSerde))
                .windowedBy(windows)
                .aggregate(
                        WindowAggregate::empty,
                        (key, value, agg) -> agg.add(value),
                        Materialized.<Long, WindowAggregate, org.apache.kafka.streams.state.WindowStore<org.apache.kafka.common.utils.Bytes, byte[]>>as("fraud-window-store")
                                .withKeySerde(Serdes.Long())
                                .withValueSerde(aggregateSerde))
                // Hold each window in the buffer until stream-time crosses
                // windowEnd + grace; only then does the closed window flush
                // downstream — so each window emits AT MOST ONCE per
                // counterparty (UC-05 acceptance criterion).
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream()
                .filter((wk, agg) -> agg.sumUsd().compareTo(fraud.thresholdUsd()) > 0)
                .map((wk, agg) -> KeyValue.pair(
                        wk.key(),
                        FraudAlert.newBuilder()
                                .setTradeId(agg.lastTradeId())
                                .setCounterpartyId(wk.key())
                                .setWindowStart(Instant.ofEpochMilli(wk.window().start()))
                                .setWindowEnd(Instant.ofEpochMilli(wk.window().end()))
                                .setWindowVolumeUsd(agg.sumUsd().setScale(4, RoundingMode.HALF_UP))
                                .setReason("VOLUME_OVER_THRESHOLD")
                                .build()));

        alerts.to(topics.alerts(), Produced.with(Serdes.Long(), alertSerde));

        return alerts;
    }
}
