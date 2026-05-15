package com.bank.fx.sanctions.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("fx.topics")
public record TopicsProperties(
        String enrichedTrades,
        String screenedTrades,
        String audit) {
}
