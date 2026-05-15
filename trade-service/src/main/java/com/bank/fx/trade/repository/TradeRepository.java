package com.bank.fx.trade.repository;

import com.bank.fx.trade.domain.TradeEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface TradeRepository extends JpaRepository<TradeEntity, UUID> {
}
