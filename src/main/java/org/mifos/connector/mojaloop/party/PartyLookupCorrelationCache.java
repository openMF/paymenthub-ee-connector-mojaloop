package org.mifos.connector.mojaloop.party;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.mifos.connector.mojaloop.config.MojaloopProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The switch's party-lookup callback (PUT /parties/{type}/{id}) carries only the party
 * identifier (and, in FSPIOP-Destination, the payer FSP), not the transaction that requested it.
 * Waiters are keyed on (payer FSP, identifier type, identifier): keyed on the identifier alone,
 * lookups from two payer tenants, or for two identifier types, were merged into one (PHEE-508). Correlating N outbound requests to N
 * callbacks by send order breaks if the switch answers out of order or drops one, so instead
 * this coalesces concurrent lookups for the same identifier into a single outbound request
 * and fans its one answer out to every transaction waiting on it.
 * <p>
 * If the switch never calls back, a stale entry is discarded (and logged) the moment the next
 * caller touches that identifier - typically a BPMN-level retry re-registering the same
 * transaction - rather than waiting on the background sweep, so a retry always gets a fresh
 * outbound attempt instead of being told a (dead) lookup is already in flight. The sweep
 * remains as a backstop for identifiers nothing ever retries, so they don't leak forever.
 */
@Component
public class PartyLookupCorrelationCache {

    private static final Logger logger = LoggerFactory.getLogger(PartyLookupCorrelationCache.class);

    private final long pendingTimeoutMs;

    private final Map<String, PendingLookup> waitersByPartyId = new HashMap<>();

    private ScheduledExecutorService sweeper;

    public PartyLookupCorrelationCache(MojaloopProperties mojaloopProperties) {
        this.pendingTimeoutMs = mojaloopProperties.partyLookupTimeoutMs();
    }

    @PostConstruct
    void start() {
        sweeper = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "party-lookup-correlation-sweeper");
            thread.setDaemon(true);
            return thread;
        });
        sweeper.scheduleWithFixedDelay(this::evictStaleEntries, pendingTimeoutMs, pendingTimeoutMs, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stop() {
        sweeper.shutdownNow();
    }

    /**
     * Registering the same transaction again while its lookup is still pending (for example a
     * retry that arrives before the timeout) is a no-op, so the callback reaches it only once.
     *
     * @return true if this is the first waiter for partyId and the caller should send the
     *         outbound lookup; false if a lookup is already in flight for it.
     */
    public synchronized boolean registerWaiter(String partyId, String transactionId) {
        return register(partyId, transactionId).first();
    }

    /**
     * What {@link #registerWaiter} did: whether this caller sends the lookup, and the entry it joined, which
     * {@link #releaseFailed} needs.
     */
    public record Registration(boolean first, Object entry) {
    }

    public synchronized Registration register(String partyId, String transactionId) {
        PendingLookup pending = waitersByPartyId.get(partyId);
        if (pending != null && isStale(pending)) {
            logAbandoned(partyId, pending, "a new lookup for the same identifier arrived");
            pending = null;
        }
        if (pending == null) {
            pending = new PendingLookup();
            waitersByPartyId.put(partyId, pending);
        }
        boolean isFirstWaiter = pending.transactionIds.isEmpty();
        pending.transactionIds.add(transactionId);
        return new Registration(isFirstWaiter, pending);
    }

    /**
     * The lookup this entry stood for couldn't be sent: removes the entry, so the next lookup goes out, and returns its
     * waiting transactions. Only if it's still the current entry for the key: a lookup that failed after its entry had
     * gone stale and been replaced mustn't release, or fail, the lookup that replaced it.
     */
    public synchronized List<String> releaseFailed(String partyId, Object entry) {
        if (entry == null || waitersByPartyId.get(partyId) != entry) {
            return List.of();
        }
        return List.copyOf(waitersByPartyId.remove(partyId).transactionIds);
    }

    public synchronized List<String> resolveWaiters(String partyId) {
        PendingLookup pending = waitersByPartyId.remove(partyId);
        return pending == null ? List.of() : List.copyOf(pending.transactionIds);
    }

    /** The waiter key for a lookup by {@code payerFspId} of {@code partyIdType}/{@code partyId}. */
    public static String key(String payerFspId, String partyIdType, String partyId) {
        return payerFspId + "|" + partyIdType + "|" + partyId;
    }

    /**
     * Resolves a callback. With the payer FSP (the callback's FSPIOP-Destination), only that payer's waiters; a callback
     * without one resolves every payer's waiters for the identifier, which is what keying on the identifier alone did.
     */
    public synchronized List<String> resolveCallback(String payerFspId, String partyIdType, String partyId) {
        if (payerFspId != null && !payerFspId.isBlank()) {
            return resolveWaiters(key(payerFspId, partyIdType, partyId));
        }
        // keyed on the identifier alone, as before PHEE-508: say so, since it merges payers' lookups
        logger.warn("Party lookup callback for {} {} has no FSPIOP-Destination: resolving every payer's lookup of it", partyIdType,
                partyId);
        String suffix = "|" + partyIdType + "|" + partyId;
        List<String> transactionIds = new ArrayList<>();
        waitersByPartyId.entrySet().removeIf(entry -> {
            if (entry.getKey().endsWith(suffix)) {
                transactionIds.addAll(entry.getValue().transactionIds);
                return true;
            }
            return false;
        });
        return List.copyOf(transactionIds);
    }

    private synchronized void evictStaleEntries() {
        waitersByPartyId.entrySet().removeIf(entry -> {
            PendingLookup pending = entry.getValue();
            boolean isStale = isStale(pending);
            if (isStale) {
                logAbandoned(entry.getKey(), pending, "the periodic sweep ran");
            }
            return isStale;
        });
    }

    private boolean isStale(PendingLookup pending) {
        return System.currentTimeMillis() - pending.registeredAtMs >= pendingTimeoutMs;
    }

    private void logAbandoned(String partyId, PendingLookup pending, String discoveredVia) {
        logger.warn("Party lookup for partyId '{}' got no callback from the switch after {}ms; " +
                        "abandoning {} waiting transaction(s), discovered because {}: {}",
                partyId, System.currentTimeMillis() - pending.registeredAtMs, pending.transactionIds.size(),
                discoveredVia, pending.transactionIds);
    }

    private static final class PendingLookup {
        private final long registeredAtMs = System.currentTimeMillis();
        private final Set<String> transactionIds = new LinkedHashSet<>();
    }
}
