package com.bank.fx.trade.hbase;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Row-key encoding for {@code fx:counterparty_profile}. Must match the
 * pre-split spec in {@code hbase/counterparty-profile.hbase} (SLC-21):
 * {@code byte[0] = salt = (counterpartyId mod 8)}, {@code byte[1..8] =
 * counterpartyId in big-endian}.
 *
 * <p>The salt prevents the classic "naive 8-byte BE Long row keys cluster
 * under the lowest region" hot-region anti-pattern. The salt is fully
 * recomputed at lookup time so {@code Get(forCounterparty(id))} stays an
 * O(1) point lookup.
 */
public final class RowKeys {

    public static final int NUM_BUCKETS = 8;

    private RowKeys() {}

    public static byte[] forCounterparty(long counterpartyId) {
        byte salt = (byte) Math.floorMod(counterpartyId, NUM_BUCKETS);
        return ByteBuffer.allocate(9)
                .order(ByteOrder.BIG_ENDIAN)
                .put(salt)
                .putLong(counterpartyId)
                .array();
    }
}
