package org.mifos.connector.mojaloop.transfer;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Remembers which transfers have a status query (GET /transfers/{id}) outstanding, so that an error callback
 * (PUT /transfers/{id}/error) answering the query can be told from one answering the prepare.
 * <p>
 * An error answering the query says nothing final about the transfer: FSPIOP's 3208 "Transfer ID not found" only
 * says the switch didn't find it when it looked, and the payer queries long before the transfer expires. On Mojaloop
 * vNext Beta1 this was seen live: the switch answered a query with 3208 0.7 s before it finished storing the prepare,
 * which it then held RESERVED. vNext also sends 3208 when its own repository read fails.
 * <p>
 * In memory only: after a connector restart the record is gone and such an error maps to REJECTED, as before.
 */
@Component
public class TransferQueryTracker {

    /**
     * How long after a query an error callback is taken as its answer. Longer than the BPMN's wait for an answer;
     * erring long is safe, as it maps a late error to PENDING (query again, then UNKNOWN) rather than releasing the
     * payer's hold.
     */
    static final Duration QUERY_ANSWER_WINDOW = Duration.ofMinutes(5);

    private final Clock clock;

    private final Map<String, Long> openUntilMillis = new ConcurrentHashMap<>();

    private ScheduledExecutorService sweeper;

    @Autowired
    public TransferQueryTracker() {
        this(Clock.systemUTC());
    }

    TransferQueryTracker(Clock clock) {
        this.clock = clock;
    }

    @PostConstruct
    void start() {
        sweeper = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "transfer-query-tracker-sweeper");
            thread.setDaemon(true);
            return thread;
        });
        long period = QUERY_ANSWER_WINDOW.toMillis();
        sweeper.scheduleWithFixedDelay(this::evictExpired, period, period, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stop() {
        if (sweeper != null) {
            sweeper.shutdownNow();
        }
    }

    /** Called when a status query is sent. */
    public void queryStarted(String transactionId) {
        if (transactionId != null) {
            openUntilMillis.put(transactionId, clock.millis() + QUERY_ANSWER_WINDOW.toMillis());
        }
    }

    /** True if a status query for this transfer was sent within the answer window. */
    public boolean hasOpenQuery(String transactionId) {
        if (transactionId == null) {
            return false;
        }
        Long until = openUntilMillis.get(transactionId);
        if (until == null) {
            return false;
        }
        if (until < clock.millis()) {
            openUntilMillis.remove(transactionId, until);
            return false;
        }
        return true;
    }

    void evictExpired() {
        long now = clock.millis();
        openUntilMillis.values().removeIf(until -> until < now);
    }

    int size() {
        return openUntilMillis.size();
    }
}
