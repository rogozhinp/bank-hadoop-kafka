package com.bank.fx.fraud.config;

import com.bank.fx.events.FraudAlert;
import com.bank.fx.fraud.topology.FraudTopologyBuilder;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.util.Map;

@Configuration
@EnableKafkaStreams
@EnableConfigurationProperties({TopicsProperties.class, FraudProperties.class})
public class StreamsTopologyConfig {

    @Bean
    public KStream<Long, FraudAlert> fraudTopology(StreamsBuilder builder,
                                                   TopicsProperties topics,
                                                   FraudProperties fraud,
                                                   KafkaProperties kafkaProperties) {
        var schemaRegistryUrl = (String) kafkaProperties.getStreams().getProperties()
                .get(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG);
        var serdeConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl,
                KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, "true");
        return FraudTopologyBuilder.build(builder, topics, fraud, serdeConfig);
    }
}
