package com.bank.fx.trade.repository;

import com.bank.fx.trade.domain.CounterpartyEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface CounterpartyRepository extends JpaRepository<CounterpartyEntity, Long> {
}
