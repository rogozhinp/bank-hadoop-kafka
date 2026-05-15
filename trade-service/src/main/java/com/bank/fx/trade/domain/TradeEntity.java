package com.bank.fx.trade.domain;

import com.bank.fx.events.Side;
import jakarta.persistence.Column;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;

@Entity
@Table(name = "trade", schema = "app")
public class TradeEntity {

    @Id
    private UUID id;

    @Column(name = "counterparty_id")
    private Long counterpartyId;

    private String pair;

    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    private Side side;

    @Column(name = "submitted_at")
    private OffsetDateTime submittedAt;

    protected TradeEntity() {
    }

    public TradeEntity(UUID id,
                       Long counterpartyId,
                       String pair,
                       BigDecimal amount,
                       Side side,
                       OffsetDateTime submittedAt) {
        this.id = id;
        this.counterpartyId = counterpartyId;
        this.pair = pair;
        this.amount = amount;
        this.side = side;
        this.submittedAt = submittedAt;
    }

    public UUID getId() {
        return id;
    }

    public Long getCounterpartyId() {
        return counterpartyId;
    }

    public String getPair() {
        return pair;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public Side getSide() {
        return side;
    }

    public OffsetDateTime getSubmittedAt() {
        return submittedAt;
    }
}
