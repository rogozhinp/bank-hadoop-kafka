package com.bank.fx.trade.hbase;

import com.bank.fx.trade.domain.CounterpartyEntity;
import com.bank.fx.trade.exception.CounterpartyNotFoundException;
import com.bank.fx.trade.repository.CounterpartyRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.lang.reflect.Field;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CounterpartyLookupServiceTest {

    @Mock CounterpartyHBaseRepository hbase;
    @Mock CounterpartyRepository pg;

    private ExecutorService backfillExecutor;
    private CounterpartyLookupService lookup;

    @BeforeEach
    void setUp() {
        // Single-thread inline executor so tests can deterministically
        // .awaitTermination() the backfill before asserting hbase.put().
        backfillExecutor = Executors.newSingleThreadExecutor();
        lookup = new CounterpartyLookupService(hbase, pg, backfillExecutor);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        backfillExecutor.shutdown();
        backfillExecutor.awaitTermination(2, TimeUnit.SECONDS);
    }

    @Test
    void returns_hbase_hit_without_touching_postgres() {
        var profile = profile(7L, "ACME");
        when(hbase.findById(7L)).thenReturn(Optional.of(profile));

        var result = lookup.lookup(7L);

        assertThat(result).isEqualTo(profile);
        verify(pg, never()).findById(any());
        verify(hbase, never()).put(any());
    }

    @Test
    void on_hbase_miss_falls_back_to_postgres_and_async_backfills() throws Exception {
        when(hbase.findById(8L)).thenReturn(Optional.empty());
        when(pg.findById(8L)).thenReturn(Optional.of(entity(8L, "BETA")));

        var result = lookup.lookup(8L);
        awaitBackfill();

        assertThat(result.id()).isEqualTo(8L);
        assertThat(result.name()).isEqualTo("BETA");
        verify(hbase).findById(8L);
        verify(pg).findById(8L);
        verify(hbase, times(1)).put(result);
    }

    @Test
    void on_hbase_failure_falls_back_to_postgres() throws Exception {
        when(hbase.findById(9L))
                .thenThrow(new HBaseAccessException("connect failed", new RuntimeException()));
        when(pg.findById(9L)).thenReturn(Optional.of(entity(9L, "GAMMA")));

        var result = lookup.lookup(9L);
        awaitBackfill();

        assertThat(result.name()).isEqualTo("GAMMA");
        verify(hbase, times(1)).put(result); // backfill still attempted
    }

    @Test
    void raises_when_neither_store_has_the_counterparty() {
        when(hbase.findById(99L)).thenReturn(Optional.empty());
        when(pg.findById(99L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> lookup.lookup(99L))
                .isInstanceOf(CounterpartyNotFoundException.class)
                .hasMessageContaining("counterparty 99 not found");

        verify(hbase, never()).put(any());
    }

    private static CounterpartyProfile profile(long id, String name) {
        return new CounterpartyProfile(id, name, "US", false, 50,
                OffsetDateTime.parse("2026-05-10T12:00:00Z").withOffsetSameInstant(ZoneOffset.UTC));
    }

    private static CounterpartyEntity entity(long id, String name) {
        // CounterpartyEntity has only a protected ctor + getters -> reflect.
        try {
            var e = CounterpartyEntity.class.getDeclaredConstructor();
            e.setAccessible(true);
            var entity = e.newInstance();
            set(entity, "id", id);
            set(entity, "name", name);
            set(entity, "country", "US");
            set(entity, "sanctioned", false);
            set(entity, "riskScore", 50);
            set(entity, "updatedAt", OffsetDateTime.parse("2026-05-10T12:00:00Z"));
            return entity;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static void set(Object target, String field, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(field);
        f.setAccessible(true);
        f.set(target, value);
    }

    private void awaitBackfill() throws InterruptedException {
        backfillExecutor.shutdown();
        boolean done = backfillExecutor.awaitTermination(2, TimeUnit.SECONDS);
        assertThat(done).as("backfill task completed").isTrue();
        // Re-arm a fresh executor so any subsequent test op doesn't
        // submit() into a terminated pool.
        backfillExecutor = Executors.newSingleThreadExecutor();
    }

    private static <T> T any() { return org.mockito.ArgumentMatchers.any(); }
}
