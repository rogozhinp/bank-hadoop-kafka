package com.bank.fx.fraud.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("fx.topics")
public record TopicsProperties(
        String screenedTrades,
        String alerts) {
}
