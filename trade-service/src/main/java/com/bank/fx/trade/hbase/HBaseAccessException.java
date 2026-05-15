package com.bank.fx.trade.hbase;

public class HBaseAccessException extends RuntimeException {
    public HBaseAccessException(String message, Throwable cause) {
        super(message, cause);
    }
}
