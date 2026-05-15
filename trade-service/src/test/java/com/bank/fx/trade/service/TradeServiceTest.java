package com.bank.fx.trade.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.bank.fx.events.Side;
import com.bank.fx.events.Trade;
import com.bank.fx.trade.config.TopicsProperties;
import com.bank.fx.trade.domain.IdempotencyEntity;
import com.bank.fx.trade.domain.TradeEntity;
import com.bank.fx.trade.dto.SubmitTradeRequest;
import com.bank.fx.trade.dto.TradeResponse;
import com.bank.fx.trade.exception.CounterpartyNotFoundException;
import com.bank.fx.trade.hbase.CounterpartyLookupService;
import com.bank.fx.trade.hbase.CounterpartyProfile;
import com.bank.fx.trade.mapper.TradeMapper;
import com.bank.fx.trade.repository.IdempotencyRepository;
import com.bank.fx.trade.repository.TradeRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mapstruct.factory.Mappers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TradeServiceTest {

    @Mock TradeRepository tradeRepo;
    @Mock CounterpartyLookupService counterpartyLookup;
    @Mock IdempotencyRepository idempotencyRepo;
    @Mock KafkaTemplate<Long, Trade> kafkaTemplate;
    @Mock TopicsProperties topics;

    private final TradeMapper mapper = Mappers.getMapper(TradeMapper.class);
    private final ObjectMapper objectMapper =
            new ObjectMapper().registerModule(new JavaTimeModule());

    private TradeService service;

    private static final SubmitTradeRequest VALID_REQUEST = new SubmitTradeRequest(
            42L, "EUR/USD", new BigDecimal("1234.5678"), Side.BUY);

    @BeforeEach
    void setup() {
        service = new TradeService(tradeRepo, counterpartyLookup, idempotencyRepo,
                kafkaTemplate, topics, mapper, objectMapper);
    }

    @Test
    void returnsCachedResponseOnIdempotencyHit() throws Exception {
        var idempotencyKey = "abc-123";
        var cached = new TradeResponse(
                UUID.fromString("11111111-1111-1111-1111-111111111111"),
                42L, "EUR/USD", new BigDecimal("1234.5678"), Side.BUY,
                OffsetDateTime.of(2026, 5, 9, 10, 0, 0, 0, ZoneOffset.UTC));
        var json = objectMapper.writeValueAsString(cached);
        when(idempotencyRepo.findById(idempotencyKey))
                .thenReturn(Optional.of(new IdempotencyEntity(
                        idempotencyKey, json, 201, OffsetDateTime.now(ZoneOffset.UTC))));

        var result = service.submit(VALID_REQUEST, idempotencyKey);

        assertThat(result.id()).isEqualTo(cached.id());
        assertThat(result.amount()).isEqualByComparingTo(cached.amount());
        verify(tradeRepo, never()).save(any());
        verify(kafkaTemplate, never()).send(any(), any(), any());
        verify(idempotencyRepo, never()).save(any());
    }

    @Test
    void throwsWhenCounterpartyMissing() {
        when(idempotencyRepo.findById("missing-cp")).thenReturn(Optional.empty());
        when(counterpartyLookup.lookup(42L))
                .thenThrow(new CounterpartyNotFoundException(42L));

        assertThatThrownBy(() -> service.submit(VALID_REQUEST, "missing-cp"))
                .isInstanceOf(CounterpartyNotFoundException.class)
                .hasMessageContaining("counterparty 42 not found");

        verify(tradeRepo, never()).save(any());
        verify(kafkaTemplate, never()).send(any(), any(), any());
    }

    @Test
    void persistsTradeAndPublishesAvroOnHappyPath() {
        when(idempotencyRepo.findById("happy-key")).thenReturn(Optional.empty());
        when(counterpartyLookup.lookup(42L)).thenReturn(new CounterpartyProfile(
                42L, "ACME", "US", false, 50,
                OffsetDateTime.of(2026, 5, 10, 12, 0, 0, 0, ZoneOffset.UTC)));
        when(topics.rawTrades()).thenReturn("trades.raw.v1");

        var result = service.submit(VALID_REQUEST, "happy-key");

        var entityCaptor = ArgumentCaptor.forClass(TradeEntity.class);
        verify(tradeRepo).save(entityCaptor.capture());
        var savedEntity = entityCaptor.getValue();

        assertThat(savedEntity.getId()).isNotNull();
        assertThat(savedEntity.getCounterpartyId()).isEqualTo(42L);
        assertThat(savedEntity.getPair()).isEqualTo("EUR/USD");
        assertThat(savedEntity.getAmount()).isEqualByComparingTo("1234.5678");
        assertThat(savedEntity.getSide()).isEqualTo(Side.BUY);

        var avroCaptor = ArgumentCaptor.forClass(Trade.class);
        verify(kafkaTemplate).send(eq("trades.raw.v1"), eq(42L), avroCaptor.capture());
        var publishedAvro = avroCaptor.getValue();
        assertThat(publishedAvro.getId()).isEqualTo(savedEntity.getId().toString());
        assertThat(publishedAvro.getCounterpartyId()).isEqualTo(42L);
        assertThat(publishedAvro.getPair()).isEqualTo("EUR/USD");
        assertThat(publishedAvro.getAmount()).isEqualByComparingTo("1234.5678");
        assertThat(publishedAvro.getSide()).isEqualTo(Side.BUY);

        var idemCaptor = ArgumentCaptor.forClass(IdempotencyEntity.class);
        verify(idempotencyRepo).save(idemCaptor.capture());
        assertThat(idemCaptor.getValue().getKey()).isEqualTo("happy-key");
        assertThat(idemCaptor.getValue().getResponseStatus()).isEqualTo(201);
        assertThat(idemCaptor.getValue().getResponseBody()).contains("EUR/USD");

        assertThat(result.id()).isEqualTo(savedEntity.getId());
        assertThat(result.counterpartyId()).isEqualTo(42L);
        assertThat(result.amount()).isEqualByComparingTo("1234.5678");
    }

    @Test
    void wrapsBrokenCachedJsonInIllegalState() {
        var idempotencyKey = "broken-cache";
        when(idempotencyRepo.findById(idempotencyKey))
                .thenReturn(Optional.of(new IdempotencyEntity(
                        idempotencyKey, "{not-valid-json", 201,
                        OffsetDateTime.now(ZoneOffset.UTC))));

        assertThatThrownBy(() -> service.submit(VALID_REQUEST, idempotencyKey))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("failed to deserialize");
    }
}
