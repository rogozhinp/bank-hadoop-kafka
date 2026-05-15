package com.bank.fx.trade.dto;

import com.bank.fx.events.Side;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;

public record TradeResponse(
        UUID id,
        Long counterpartyId,
        String pair,
        BigDecimal amount,
        Side side,
        OffsetDateTime submittedAt
) {
}
