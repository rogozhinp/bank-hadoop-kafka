package com.bank.fx.fraud.topology;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.bank.fx.events.EnrichedTrade;

import java.math.BigDecimal;

/**
 * Per-window running state for the fraud detector. {@code lastTradeId} is
 * carried so the alert points operators at one of the trades that pushed the
 * window over the threshold (the latest one wins on ties).
 *
 * Serialized via Spring's JsonSerde — keeps the internal aggregate topic
 * (changelog + state-store) free of an Avro schema we don't need anywhere
 * else.
 */
public record WindowAggregate(BigDecimal sumUsd, String lastTradeId) {

    public static WindowAggregate empty() {
        return new WindowAggregate(BigDecimal.ZERO.setScale(4), "");
    }

    @JsonCreator
    public WindowAggregate(@JsonProperty("sumUsd") BigDecimal sumUsd,
                           @JsonProperty("lastTradeId") String lastTradeId) {
        this.sumUsd = sumUsd;
        this.lastTradeId = lastTradeId;
    }

    public WindowAggregate add(EnrichedTrade trade) {
        return new WindowAggregate(
                sumUsd.add(trade.getValuationUsd()),
                trade.getTrade().getId());
    }
}
