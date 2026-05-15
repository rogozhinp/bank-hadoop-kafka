package com.bank.fx.trade.hbase;

import com.bank.fx.trade.exception.CounterpartyNotFoundException;
import com.bank.fx.trade.repository.CounterpartyRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutorService;

/**
 * Cache-aside lookup that the trade-service hot path consults before
 * persisting a trade.
 *
 * <ol>
 *   <li>HBase point Get -- O(1), in-memory blockcache hit on a warm cluster.</li>
 *   <li>On miss, fall back to Postgres (source-of-truth).</li>
 *   <li>Async-backfill the row into HBase so the next lookup hits the cache.</li>
 *   <li>If both stores miss, the counterparty truly doesn't exist -- raise.</li>
 * </ol>
 *
 * <p>Backfill is fire-and-forget: failures are logged but never block the
 * request path. The next miss will retry the backfill anyway.
 */
@Service
public class CounterpartyLookupService {

    private static final Logger log = LoggerFactory.getLogger(CounterpartyLookupService.class);

    private final CounterpartyHBaseRepository hbase;
    private final CounterpartyRepository pg;
    private final ExecutorService backfillExecutor;

    public CounterpartyLookupService(CounterpartyHBaseRepository hbase,
                                     CounterpartyRepository pg,
                                     ExecutorService hbaseBackfillExecutor) {
        this.hbase = hbase;
        this.pg = pg;
        this.backfillExecutor = hbaseBackfillExecutor;
    }

    public CounterpartyProfile lookup(long counterpartyId) {
        try {
            var hot = hbase.findById(counterpartyId);
            if (hot.isPresent()) return hot.get();
        } catch (HBaseAccessException e) {
            // Don't break the request path on a transient HBase issue --
            // degrade gracefully to Postgres. The next attempt will retry HBase.
            log.warn("HBase lookup failed for counterparty {} -- falling back to Postgres",
                    counterpartyId, e);
        }

        var cold = pg.findById(counterpartyId)
                .orElseThrow(() -> new CounterpartyNotFoundException(counterpartyId));
        var profile = CounterpartyProfile.from(cold);

        backfillExecutor.submit(() -> {
            try {
                hbase.put(profile);
            } catch (Exception e) {
                log.warn("HBase backfill failed for counterparty {}", counterpartyId, e);
            }
        });

        return profile;
    }
}
