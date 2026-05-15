package com.bank.fx.trade.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("fx.topics")
public record TopicsProperties(String rawTrades) {
}
