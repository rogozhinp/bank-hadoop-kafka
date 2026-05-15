package com.bank.fx.trade.hbase;

import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Configuration
@EnableConfigurationProperties(HBaseProperties.class)
public class HBaseConfig {

    /**
     * HBase {@link Connection} is heavyweight, thread-safe, and meant to be
     * shared. Spring closes it during context shutdown so the ZooKeeper
     * session and socket pool are released cleanly.
     */
    @Bean(destroyMethod = "close")
    public Connection hbaseConnection(HBaseProperties props) throws IOException {
        var conf = HBaseConfiguration.create();
        conf.set("hbase.zookeeper.quorum", props.zookeeperQuorum());
        conf.set("hbase.zookeeper.property.clientPort", String.valueOf(props.zookeeperPort()));
        // Don't let a slow/missing HBase block the trade-service for minutes
        // at startup -- fail fast instead so the operator sees the problem.
        conf.set("hbase.client.retries.number", "3");
        conf.set("hbase.client.pause", "200");
        conf.set("zookeeper.recovery.retry", "1");
        return ConnectionFactory.createConnection(conf);
    }

    @Bean
    public TableName counterpartyProfileTable(HBaseProperties props) {
        return TableName.valueOf(props.table());
    }

    /**
     * Async backfill executor. Cache misses go to Postgres synchronously
     * (the trade can't proceed without the profile) and the resulting
     * write to HBase is fired here off-thread so the request path doesn't
     * pay the put latency.
     */
    @Bean(destroyMethod = "shutdown")
    public ExecutorService hbaseBackfillExecutor(HBaseProperties props) {
        var threads = Math.max(1, props.backfillThreads());
        return Executors.newFixedThreadPool(threads, r -> {
            var t = new Thread(r, "hbase-backfill");
            t.setDaemon(true);
            return t;
        });
    }
}
