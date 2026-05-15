package com.bank.fx.trade.exception;

public class CounterpartyNotFoundException extends RuntimeException {

    public CounterpartyNotFoundException(long counterpartyId) {
        super("counterparty " + counterpartyId + " not found");
    }
}
