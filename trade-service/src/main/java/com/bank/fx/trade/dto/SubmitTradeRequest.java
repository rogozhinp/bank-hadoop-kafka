package com.bank.fx.trade.dto;

import com.bank.fx.events.Side;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record SubmitTradeRequest(
        @NotNull Long counterpartyId,
        @NotBlank String pair,
        @NotNull @Positive @DecimalMin("0.0001") @Digits(integer = 14, fraction = 4) BigDecimal amount,
        @NotNull Side side
) {
}
