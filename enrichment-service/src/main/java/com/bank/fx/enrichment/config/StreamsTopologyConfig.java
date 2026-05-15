package com.bank.fx.enrichment.config;

import com.bank.fx.enrichment.topology.EnrichmentTopologyBuilder;
import com.bank.fx.events.EnrichedTrade;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;

import java.time.Clock;
import java.util.Map;

@Configuration
@EnableKafkaStreams
@EnableConfigurationProperties(TopicsProperties.class)
public class StreamsTopologyConfig {

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    public KStream<Long, EnrichedTrade> enrichmentTopology(StreamsBuilder builder,
                                                           TopicsProperties topics,
                                                           KafkaProperties kafkaProperties,
                                                           Clock clock) {
        var schemaRegistryUrl = (String) kafkaProperties.getStreams().getProperties()
                .get(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG);
        var serdeConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl,
                KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, "true");
        return EnrichmentTopologyBuilder.build(builder, topics, serdeConfig, clock);
    }
}
