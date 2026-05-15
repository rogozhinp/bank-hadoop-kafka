package com.bank.fx.trade.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.OffsetDateTime;

@Entity
@Table(name = "idempotency_key", schema = "app")
public class IdempotencyEntity {

    @Id
    @Column(name = "key")
    private String key;

    @Column(name = "response_body")
    private String responseBody;

    @Column(name = "response_status")
    private Integer responseStatus;

    @Column(name = "created_at")
    private OffsetDateTime createdAt;

    protected IdempotencyEntity() {
    }

    public IdempotencyEntity(String key, String responseBody, Integer responseStatus, OffsetDateTime createdAt) {
        this.key = key;
        this.responseBody = responseBody;
        this.responseStatus = responseStatus;
        this.createdAt = createdAt;
    }

    public String getKey() {
        return key;
    }

    public String getResponseBody() {
        return responseBody;
    }

    public Integer getResponseStatus() {
        return responseStatus;
    }

    public OffsetDateTime getCreatedAt() {
        return createdAt;
    }
}
