package org.mifos.connector.mojaloop.transfer;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.Test;

class TransferQueryTrackerTest {

    private static final class MutableClock extends Clock {

        private Instant now = Instant.parse("2026-11-21T07:20:00Z");

        void advance(Duration d) {
            now = now.plus(d);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    @Test
    void queryIsOpenWithinTheAnswerWindow() {
        MutableClock clock = new MutableClock();
        TransferQueryTracker tracker = new TransferQueryTracker(clock);

        tracker.queryStarted("tx-1", false);
        tracker.queryStarted("tx-2", true);
        clock.advance(Duration.ofSeconds(30));

        assertThat(tracker.openQuery("tx-1")).isEqualTo(TransferQueryTracker.OpenQuery.BEFORE_EXPIRY);
        assertThat(tracker.openQuery("tx-2")).isEqualTo(TransferQueryTracker.OpenQuery.AFTER_EXPIRY);
        assertThat(tracker.openQuery("tx-3")).isEqualTo(TransferQueryTracker.OpenQuery.NONE);
        assertThat(tracker.openQuery(null)).isEqualTo(TransferQueryTracker.OpenQuery.NONE);
    }

    @Test
    void queryClosesAfterTheAnswerWindow() {
        MutableClock clock = new MutableClock();
        TransferQueryTracker tracker = new TransferQueryTracker(clock);

        tracker.queryStarted("tx-1", false);
        clock.advance(TransferQueryTracker.QUERY_ANSWER_WINDOW.plusSeconds(1));

        assertThat(tracker.openQuery("tx-1")).isEqualTo(TransferQueryTracker.OpenQuery.NONE);
        assertThat(tracker.size()).isZero();
    }

    @Test
    void aNewQueryExtendsTheWindowAndSweepDropsExpiredEntries() {
        MutableClock clock = new MutableClock();
        TransferQueryTracker tracker = new TransferQueryTracker(clock);

        tracker.queryStarted("tx-1", false);
        tracker.queryStarted("tx-2", true);
        clock.advance(Duration.ofMinutes(4));
        tracker.queryStarted("tx-1", false);
        clock.advance(Duration.ofMinutes(2));
        tracker.evictExpired();

        assertThat(tracker.openQuery("tx-1")).isEqualTo(TransferQueryTracker.OpenQuery.BEFORE_EXPIRY);
        assertThat(tracker.size()).isEqualTo(1);
    }
}
