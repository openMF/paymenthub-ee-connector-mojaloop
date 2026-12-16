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

    /** What is known about the status query outstanding for a transfer. */
    public enum OpenQuery {
        /** No status query outstanding: an error callback answers the prepare. */
        NONE,
        /** A query sent before the transfer's expiry: the switch may still commit the transfer. */
        BEFORE_EXPIRY,
        /** A query sent after the transfer's expiry: the switch can no longer commit it. */
        AFTER_EXPIRY
    }

    private record Entry(long openUntilMillis, boolean afterExpiry) {}

    private final Map<String, Entry> open = new ConcurrentHashMap<>();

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

    /**
     * Called when a status query is sent.
     *
     * @param afterExpiry
     *            whether the transfer's expiry had passed when the query was sent
     */
    public void queryStarted(String transactionId, boolean afterExpiry) {
        if (transactionId != null) {
            open.put(transactionId, new Entry(clock.millis() + QUERY_ANSWER_WINDOW.toMillis(), afterExpiry));
        }
    }

    /** The status query outstanding for this transfer, if one was sent within the answer window. */
    public OpenQuery openQuery(String transactionId) {
        if (transactionId == null) {
            return OpenQuery.NONE;
        }
        Entry entry = open.get(transactionId);
        if (entry == null) {
            return OpenQuery.NONE;
        }
        if (entry.openUntilMillis() < clock.millis()) {
            open.remove(transactionId, entry);
            return OpenQuery.NONE;
        }
        return entry.afterExpiry() ? OpenQuery.AFTER_EXPIRY : OpenQuery.BEFORE_EXPIRY;
    }

    void evictExpired() {
        long now = clock.millis();
        open.values().removeIf(entry -> entry.openUntilMillis() < now);
    }

    int size() {
        return open.size();
    }
}
