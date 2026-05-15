package com.bank.fx.trade.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.bank.fx.events.Trade;
import com.bank.fx.trade.config.TopicsProperties;
import com.bank.fx.trade.domain.IdempotencyEntity;
import com.bank.fx.trade.domain.TradeEntity;
import com.bank.fx.trade.dto.SubmitTradeRequest;
import com.bank.fx.trade.dto.TradeResponse;
import com.bank.fx.trade.hbase.CounterpartyLookupService;
import com.bank.fx.trade.mapper.TradeMapper;
import com.bank.fx.trade.repository.IdempotencyRepository;
import com.bank.fx.trade.repository.TradeRepository;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.UUID;

@Service
public class TradeService {

    private final TradeRepository tradeRepo;
    private final CounterpartyLookupService counterpartyLookup;
    private final IdempotencyRepository idempotencyRepo;
    private final KafkaTemplate<Long, Trade> kafkaTemplate;
    private final TopicsProperties topics;
    private final TradeMapper mapper;
    private final ObjectMapper objectMapper;

    public TradeService(TradeRepository tradeRepo,
                        CounterpartyLookupService counterpartyLookup,
                        IdempotencyRepository idempotencyRepo,
                        KafkaTemplate<Long, Trade> kafkaTemplate,
                        TopicsProperties topics,
                        TradeMapper mapper,
                        ObjectMapper objectMapper) {
        this.tradeRepo = tradeRepo;
        this.counterpartyLookup = counterpartyLookup;
        this.idempotencyRepo = idempotencyRepo;
        this.kafkaTemplate = kafkaTemplate;
        this.topics = topics;
        this.mapper = mapper;
        this.objectMapper = objectMapper;
    }

    /**
     * Atomic submit: persists the trade in Postgres and publishes a Trade Avro event
     * to Kafka under a single chained transaction.
     *
     * <p>Order: JPA commits first (inner), Kafka commits second (outer). If JPA
     * fails, Kafka tx is rolled back too — clean. If Kafka fails after JPA
     * commits, you get an orphan row in Postgres (rare); production-grade
     * exactly-once would use the outbox pattern + Debezium.
     */
    @Transactional("chainedTm")
    public TradeResponse submit(SubmitTradeRequest request, String idempotencyKey) {
        var existing = idempotencyRepo.findById(idempotencyKey);
        if (existing.isPresent()) {
            return deserialize(existing.get().getResponseBody());
        }

        // SLC-22: hot-path lookup. Throws CounterpartyNotFoundException when
        // neither HBase nor Postgres has the cpty; on cache miss the row is
        // async-backfilled into HBase so subsequent trades hit the cache.
        counterpartyLookup.lookup(request.counterpartyId());

        var entity = new TradeEntity(
                UUID.randomUUID(),
                request.counterpartyId(),
                request.pair(),
                request.amount(),
                request.side(),
                OffsetDateTime.now());
        tradeRepo.save(entity);

        kafkaTemplate.send(topics.rawTrades(), entity.getCounterpartyId(), mapper.toAvro(entity));

        var response = mapper.toResponse(entity);
        idempotencyRepo.save(new IdempotencyEntity(
                idempotencyKey, serialize(response), 201, OffsetDateTime.now()));
        return response;
    }

    private String serialize(TradeResponse response) {
        try {
            return objectMapper.writeValueAsString(response);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("failed to serialize trade response", e);
        }
    }

    private TradeResponse deserialize(String body) {
        try {
            return objectMapper.readValue(body, TradeResponse.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("failed to deserialize cached idempotent response", e);
        }
    }
}
