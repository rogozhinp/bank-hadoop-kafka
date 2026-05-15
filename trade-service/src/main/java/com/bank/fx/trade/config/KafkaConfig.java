package com.bank.fx.trade.config;

import com.bank.fx.events.Trade;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.transaction.ChainedKafkaTransactionManager;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.orm.jpa.JpaTransactionManager;

import java.util.HashMap;

@Configuration
@EnableKafka
@EnableConfigurationProperties(TopicsProperties.class)
public class KafkaConfig {

    /**
     * Idempotent + transactional producer. The transactional id prefix lets
     * Spring Kafka pick a unique id per producer instance, which is required for
     * producer fencing across multi-replica deployments.
     */
    @Bean
    public ProducerFactory<Long, Trade> tradeProducerFactory(KafkaProperties properties) {
        var configs = new HashMap<String, Object>(properties.buildProducerProperties(null));
        var factory = new DefaultKafkaProducerFactory<Long, Trade>(configs);
        factory.setTransactionIdPrefix(properties.getProducer().getTransactionIdPrefix());
        return factory;
    }

    @Bean
    public KafkaTemplate<Long, Trade> tradeKafkaTemplate(ProducerFactory<Long, Trade> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public KafkaTransactionManager<Long, Trade> kafkaTransactionManager(ProducerFactory<Long, Trade> producerFactory) {
        return new KafkaTransactionManager<>(producerFactory);
    }

    /**
     * Chained TM. Order is "commit order": JPA commits first (inner), Kafka
     * commits second (outer). If Kafka fails after JPA commits, JPA can't be
     * rolled back — that's the inherent limitation of best-effort 1.5PC. For
     * stronger atomicity, replace with the outbox pattern + Debezium.
     */
    @SuppressWarnings("deprecation")
    @Bean(name = "chainedTm")
    public ChainedKafkaTransactionManager<Object, Object> chainedTransactionManager(
            JpaTransactionManager jpaTransactionManager,
            KafkaTransactionManager<Long, Trade> kafkaTransactionManager) {
        return new ChainedKafkaTransactionManager<>(jpaTransactionManager, kafkaTransactionManager);
    }
}
