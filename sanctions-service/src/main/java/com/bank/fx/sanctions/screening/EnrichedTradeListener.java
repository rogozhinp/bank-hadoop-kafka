package com.bank.fx.sanctions.screening;

import com.bank.fx.events.EnrichedTrade;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class EnrichedTradeListener {

    private final ScreeningService screening;

    public EnrichedTradeListener(ScreeningService screening) {
        this.screening = screening;
    }

    @KafkaListener(
            topics = "${fx.topics.enriched-trades}",
            containerFactory = "screeningContainerFactory")
    public void onEnrichedTrade(ConsumerRecord<Long, EnrichedTrade> record) {
        screening.route(record.key(), record.value());
    }
}
