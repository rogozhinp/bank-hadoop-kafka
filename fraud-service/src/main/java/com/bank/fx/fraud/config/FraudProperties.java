package com.bank.fx.fraud.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.math.BigDecimal;
import java.time.Duration;

@ConfigurationProperties("fx.fraud")
public record FraudProperties(
        Duration windowSize,
        Duration grace,
        BigDecimal thresholdUsd) {
}
