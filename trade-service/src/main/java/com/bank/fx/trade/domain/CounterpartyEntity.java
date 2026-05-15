package com.bank.fx.trade.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.OffsetDateTime;

@Entity
@Table(name = "counterparty", schema = "app")
public class CounterpartyEntity {

    @Id
    private Long id;

    private String name;

    private String country;

    private boolean sanctioned;

    @Column(name = "risk_score")
    private Integer riskScore;

    @Column(name = "updated_at")
    private OffsetDateTime updatedAt;

    protected CounterpartyEntity() {
    }

    public Long getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getCountry() {
        return country;
    }

    public boolean isSanctioned() {
        return sanctioned;
    }

    public Integer getRiskScore() {
        return riskScore;
    }

    public OffsetDateTime getUpdatedAt() {
        return updatedAt;
    }
}
