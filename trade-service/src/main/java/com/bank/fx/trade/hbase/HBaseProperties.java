package com.bank.fx.trade.hbase;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("fx.hbase")
public record HBaseProperties(
        String zookeeperQuorum,
        int zookeeperPort,
        String table,
        int backfillThreads) {
}
