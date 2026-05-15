package com.bank.fx.sanctions.screening;

import com.bank.fx.events.EnrichedTrade;
import com.bank.fx.sanctions.config.TopicsProperties;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class ScreeningService {

    private final KafkaTemplate<Long, EnrichedTrade> kafkaTemplate;
    private final TopicsProperties topics;

    public ScreeningService(KafkaTemplate<Long, EnrichedTrade> screenedKafkaTemplate,
                            TopicsProperties topics) {
        this.kafkaTemplate = screenedKafkaTemplate;
        this.topics = topics;
    }

    public Decision route(Long key, EnrichedTrade enriched) {
        if (enriched.getCounterparty().getSanctioned()) {
            kafkaTemplate.send(topics.audit(), key, enriched);
            return Decision.SANCTIONED;
        }
        kafkaTemplate.send(topics.screenedTrades(), key, enriched);
        return Decision.PASSED;
    }

    public enum Decision { SANCTIONED, PASSED }
}
