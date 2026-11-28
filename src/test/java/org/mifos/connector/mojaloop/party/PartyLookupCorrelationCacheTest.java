package org.mifos.connector.mojaloop.party;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.mifos.connector.mojaloop.config.MojaloopProperties;

class PartyLookupCorrelationCacheTest {

    private static PartyLookupCorrelationCache cache(long timeoutMs) {
        return new PartyLookupCorrelationCache(new MojaloopProperties(true, false, 100, timeoutMs));
    }

    @Test
    void onlyTheFirstWaiterSendsTheLookupAndTheAnswerReachesEveryWaiter() {
        PartyLookupCorrelationCache cache = cache(60_000);

        assertThat(cache.registerWaiter("123", "tx-1")).isTrue();
        assertThat(cache.registerWaiter("123", "tx-2")).isFalse();

        assertThat(cache.resolveWaiters("123")).containsExactly("tx-1", "tx-2");
        assertThat(cache.resolveWaiters("123")).isEmpty();
    }

    @Test
    void aTransactionRegisteredTwiceIsAnsweredOnce() {
        PartyLookupCorrelationCache cache = cache(60_000);

        assertThat(cache.registerWaiter("123", "tx-1")).isTrue();
        assertThat(cache.registerWaiter("123", "tx-1")).isFalse();

        assertThat(cache.resolveWaiters("123")).containsExactly("tx-1");
    }

    @Test
    void aStaleLookupIsDiscardedSoTheNextCallerSendsAFreshOne() {
        PartyLookupCorrelationCache cache = cache(0);

        assertThat(cache.registerWaiter("123", "tx-1")).isTrue();
        assertThat(cache.registerWaiter("123", "tx-2")).isTrue();

        assertThat(cache.resolveWaiters("123")).containsExactly("tx-2");
    }

    /** PHEE-508: keyed on the identifier alone, two payer tenants' lookups were merged. */
    @Test
    void twoPayerFspsLookingUpOneIdentifierEachGetTheirOwnAnswer() {
        PartyLookupCorrelationCache cache = cache(60_000);
        String green = PartyLookupCorrelationCache.key("greenbank", "MSISDN", "123");
        String blue = PartyLookupCorrelationCache.key("bluebank", "MSISDN", "123");

        assertThat(cache.registerWaiter(green, "tx-green")).isTrue();
        assertThat(cache.registerWaiter(blue, "tx-blue")).isTrue();

        assertThat(cache.resolveCallback("bluebank", "MSISDN", "123")).containsExactly("tx-blue");
        assertThat(cache.resolveCallback("greenbank", "MSISDN", "123")).containsExactly("tx-green");
    }

    @Test
    void theIdentifierTypeIsPartOfTheKey() {
        PartyLookupCorrelationCache cache = cache(60_000);

        assertThat(cache.registerWaiter(PartyLookupCorrelationCache.key("greenbank", "MSISDN", "123"), "tx-1")).isTrue();
        assertThat(cache.registerWaiter(PartyLookupCorrelationCache.key("greenbank", "ACCOUNT_ID", "123"), "tx-2")).isTrue();

        assertThat(cache.resolveCallback("greenbank", "ACCOUNT_ID", "123")).containsExactly("tx-2");
    }

    @Test
    void aCallbackWithoutADestinationResolvesEveryPayersWaitersForTheIdentifier() {
        PartyLookupCorrelationCache cache = cache(60_000);
        cache.registerWaiter(PartyLookupCorrelationCache.key("greenbank", "MSISDN", "123"), "tx-green");
        cache.registerWaiter(PartyLookupCorrelationCache.key("bluebank", "MSISDN", "123"), "tx-blue");
        cache.registerWaiter(PartyLookupCorrelationCache.key("bluebank", "MSISDN", "999"), "tx-other");

        assertThat(cache.resolveCallback(null, "MSISDN", "123")).containsExactlyInAnyOrder("tx-green", "tx-blue");
        assertThat(cache.resolveCallback("bluebank", "MSISDN", "999")).containsExactly("tx-other");
    }

    /** A lookup that failed after its entry went stale and was replaced mustn't release the lookup that replaced it. */
    @Test
    void aFailedLookupReleasesOnlyItsOwnEntry() {
        PartyLookupCorrelationCache cache = cache(0);
        String key = PartyLookupCorrelationCache.key("greenbank", "MSISDN", "123");
        Object first = cache.register(key, "tx-1").entry();
        Object second = cache.register(key, "tx-2").entry();

        assertThat(cache.releaseFailed(key, first)).isEmpty();
        assertThat(cache.releaseFailed(key, second)).containsExactly("tx-2");
    }
}
