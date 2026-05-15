package com.bank.fx.sanctions.config;

import com.bank.fx.events.EnrichedTrade;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.HashMap;

@Configuration
@EnableKafka
@EnableConfigurationProperties(TopicsProperties.class)
public class KafkaConfig {

    /**
     * Transactional producer factory. Spring picks a unique transactional.id
     * per producer instance from the prefix; required for producer fencing
     * across multiple sanctions-service replicas.
     */
    @Bean
    public ProducerFactory<Long, EnrichedTrade> screenedProducerFactory(KafkaProperties properties) {
        var configs = new HashMap<String, Object>(properties.buildProducerProperties(null));
        var factory = new DefaultKafkaProducerFactory<Long, EnrichedTrade>(configs);
        factory.setTransactionIdPrefix(properties.getProducer().getTransactionIdPrefix());
        return factory;
    }

    @Bean
    public KafkaTemplate<Long, EnrichedTrade> screenedKafkaTemplate(
            ProducerFactory<Long, EnrichedTrade> screenedProducerFactory) {
        return new KafkaTemplate<>(screenedProducerFactory);
    }

    @Bean
    public KafkaTransactionManager<Long, EnrichedTrade> kafkaTransactionManager(
            ProducerFactory<Long, EnrichedTrade> screenedProducerFactory) {
        return new KafkaTransactionManager<>(screenedProducerFactory);
    }

    /**
     * Per-listener consumer factory: forces the consumer's group.instance
     * scope and isolation level even if a future starter overrides the global
     * defaults.
     */
    @Bean
    public ConsumerFactory<Long, EnrichedTrade> screeningConsumerFactory(KafkaProperties properties) {
        var configs = new HashMap<String, Object>(properties.buildConsumerProperties(null));
        configs.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return new DefaultKafkaConsumerFactory<>(configs);
    }

    /**
     * The container properties' transactionManager is the hook that turns each
     * poll into a consume-process-produce transaction: on listener success the
     * container calls producer.sendOffsetsToTransaction(...) before commit, so
     * the screened/audit writes and the source-topic offsets land atomically.
     * On listener exception the transaction aborts and the consumer rewinds
     * to the last committed offset on the next poll.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<Long, EnrichedTrade> screeningContainerFactory(
            ConsumerFactory<Long, EnrichedTrade> screeningConsumerFactory,
            KafkaTransactionManager<Long, EnrichedTrade> kafkaTransactionManager) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Long, EnrichedTrade>();
        factory.setConsumerFactory(screeningConsumerFactory);
        var containerProps = factory.getContainerProperties();
        containerProps.setKafkaAwareTransactionManager(kafkaTransactionManager);
        containerProps.setEosMode(ContainerProperties.EOSMode.V2);
        return factory;
    }
}
