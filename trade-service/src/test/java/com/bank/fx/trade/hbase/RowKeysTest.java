package com.bank.fx.trade.hbase;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RowKeysTest {

    @Test
    void encoding_is_one_salt_byte_plus_eight_be_id_bytes() {
        // counterpartyId = 1 -> salt = 1 mod 8 = 0x01
        var key = RowKeys.forCounterparty(1L);
        assertThat(key).hasSize(9);
        assertThat(key[0]).isEqualTo((byte) 1);
        assertThat(java.nio.ByteBuffer.wrap(key, 1, 8).getLong()).isEqualTo(1L);
    }

    @Test
    void salt_buckets_are_in_range_for_a_variety_of_ids() {
        for (long id : new long[] {0, 1, 7, 8, 17, 1234567890L, Long.MAX_VALUE}) {
            var key = RowKeys.forCounterparty(id);
            int salt = key[0] & 0xFF;
            assertThat(salt)
                    .as("salt for id=%d", id)
                    .isBetween(0, RowKeys.NUM_BUCKETS - 1);
            assertThat(java.nio.ByteBuffer.wrap(key, 1, 8).getLong()).isEqualTo(id);
        }
    }

    @Test
    void salt_handles_negative_ids_via_floorMod() {
        // Math.floorMod yields a non-negative result for negative ids,
        // unlike `%`. Without floorMod a negative id would produce a
        // negative salt byte that doesn't map onto any pre-split region.
        var key = RowKeys.forCounterparty(-1L);
        int salt = key[0] & 0xFF;
        assertThat(salt).isBetween(0, RowKeys.NUM_BUCKETS - 1);
    }

    @Test
    void encoding_is_deterministic_across_calls() {
        assertThat(RowKeys.forCounterparty(42L))
                .isEqualTo(RowKeys.forCounterparty(42L));
    }
}
