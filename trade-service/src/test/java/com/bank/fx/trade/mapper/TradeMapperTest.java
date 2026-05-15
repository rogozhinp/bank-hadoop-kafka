package com.bank.fx.trade.mapper;

import com.bank.fx.events.Side;
import com.bank.fx.trade.domain.TradeEntity;
import org.junit.jupiter.api.Test;
import org.mapstruct.factory.Mappers;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TradeMapperTest {

    private final TradeMapper mapper = Mappers.getMapper(TradeMapper.class);

    @Test
    void mapsEntityFieldsIntoAvroRecord() {
        var id = UUID.fromString("11111111-1111-1111-1111-111111111111");
        var submittedAt = OffsetDateTime.of(2026, 5, 9, 10, 15, 0, 0, ZoneOffset.UTC);
        var entity = new TradeEntity(id, 42L, "EUR/USD",
                new BigDecimal("1234.5678"), Side.BUY, submittedAt);

        var avro = mapper.toAvro(entity);

        assertThat(avro.getId()).isEqualTo(id.toString());
        assertThat(avro.getCounterpartyId()).isEqualTo(42L);
        assertThat(avro.getPair()).isEqualTo("EUR/USD");
        assertThat(avro.getAmount()).isEqualByComparingTo("1234.5678");
        assertThat(avro.getSide()).isEqualTo(Side.BUY);
        assertThat(avro.getSubmittedAt()).isEqualTo(submittedAt.toInstant());
    }

    @Test
    void mapStructGeneratesEntityToResponse() {
        var entity = new TradeEntity(UUID.randomUUID(), 7L, "USD/RUB",
                new BigDecimal("99.0001"), Side.SELL,
                OffsetDateTime.now(ZoneOffset.UTC));

        var response = mapper.toResponse(entity);

        assertThat(response.id()).isEqualTo(entity.getId());
        assertThat(response.counterpartyId()).isEqualTo(7L);
        assertThat(response.pair()).isEqualTo("USD/RUB");
        assertThat(response.amount()).isEqualByComparingTo("99.0001");
        assertThat(response.side()).isEqualTo(Side.SELL);
        assertThat(response.submittedAt()).isEqualTo(entity.getSubmittedAt());
    }
}
