package com.bank.fx.sanctions.screening;

import com.bank.fx.events.Counterparty;
import com.bank.fx.events.EnrichedTrade;
import com.bank.fx.events.Side;
import com.bank.fx.events.Trade;
import com.bank.fx.sanctions.config.TopicsProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

class ScreeningServiceTest {

    private static final String SCREENED = "trades.screened.v1";
    private static final String AUDIT = "audit.v1";
    private static final Instant NOW = Instant.parse("2026-05-10T12:00:00Z");

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<Long, EnrichedTrade> template = mock(KafkaTemplate.class);
    private final TopicsProperties topics = new TopicsProperties("trades.enriched.v1", SCREENED, AUDIT);
    private ScreeningService service;

    @BeforeEach
    void setUp() {
        service = new ScreeningService(template, topics);
    }

    @Test
    void routes_sanctioned_counterparty_to_audit_topic() {
        var enriched = enrichedFor(7L, /* sanctioned */ true);

        var decision = service.route(7L, enriched);

        assertEquals(ScreeningService.Decision.SANCTIONED, decision);
        verify(template).send(eq(AUDIT), eq(7L), eq(enriched));
        verifyNoMoreInteractions(template);
    }

    @Test
    void routes_clean_counterparty_to_screened_topic() {
        var enriched = enrichedFor(8L, /* sanctioned */ false);

        var decision = service.route(8L, enriched);

        assertEquals(ScreeningService.Decision.PASSED, decision);
        verify(template).send(eq(SCREENED), eq(8L), eq(enriched));
        verifyNoMoreInteractions(template);
    }

    private static EnrichedTrade enrichedFor(long counterpartyId, boolean sanctioned) {
        var counterparty = Counterparty.newBuilder()
                .setId(counterpartyId)
                .setName("ACME-" + counterpartyId)
                .setCountry("US")
                .setSanctioned(sanctioned)
                .setRiskScore(50)
                .setUpdatedAt(NOW)
                .build();
        var trade = Trade.newBuilder()
                .setId("t-" + counterpartyId)
                .setCounterpartyId(counterpartyId)
                .setPair("EUR/USD")
                .setAmount(new BigDecimal("100.0000"))
                .setSide(Side.BUY)
                .setSubmittedAt(NOW)
                .build();
        return EnrichedTrade.newBuilder()
                .setTrade(trade)
                .setCounterparty(counterparty)
                .setRate(new BigDecimal("1.10000000"))
                .setValuationUsd(new BigDecimal("110.0000"))
                .setStaleRate(false)
                .build();
    }
}
