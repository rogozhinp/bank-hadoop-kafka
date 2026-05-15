package com.bank.fx.trade.hbase;

import com.bank.fx.trade.domain.CounterpartyEntity;

import java.time.OffsetDateTime;

/**
 * Wire-shape projection of a counterparty as the trade-service consumes it
 * on the hot path. Independent of {@link CounterpartyEntity} so callers
 * don't drag JPA proxies around.
 */
public record CounterpartyProfile(
        long id,
        String name,
        String country,
        boolean sanctioned,
        int riskScore,
        OffsetDateTime updatedAt) {

    public static CounterpartyProfile from(CounterpartyEntity e) {
        return new CounterpartyProfile(
                e.getId(),
                e.getName(),
                e.getCountry(),
                e.isSanctioned(),
                e.getRiskScore() == null ? 0 : e.getRiskScore(),
                e.getUpdatedAt());
    }
}
