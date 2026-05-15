package com.bank.fx.enrichment.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("fx.topics")
public record TopicsProperties(
        String rawTrades,
        String counterparties,
        String fxRates,
        String enrichedTrades) {
}
