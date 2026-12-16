package org.mifos.connector.mojaloop.inbound;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * PHEE-565: a repeated inbound quote started a second payee workflow, and a repeated transfer could then credit the
 * payee a second time. The fake broker below refuses a message whose name and ID are already buffered, as Zeebe does.
 */
class InboundDuplicateGuardTest {

    private record Published(String name, String correlationKey, String messageId, Duration ttl) {}

    private final List<Published> published = new ArrayList<>();
    private final Set<String> buffered = new HashSet<>();

    private final InboundDuplicateGuard guard = new InboundDuplicateGuard((name, correlationKey, messageId, ttl, variables) -> {
        if (!buffered.add(name + "/" + messageId)) {
            throw new ClientStatusException(Status.ALREADY_EXISTS, null);
        }
        published.add(new Published(name, correlationKey, messageId, ttl));
    }, Duration.ofMinutes(10), Duration.ofHours(1));

    @Test
    void aRepeatedQuoteStartsNoSecondWorkflow() {
        assertThat(guard.claimQuote("quote-1")).isTrue();
        assertThat(guard.claimQuote("quote-1")).isFalse();
        assertThat(guard.claimQuote("quote-2")).isTrue();

        assertThat(published).extracting(Published::name).containsOnly("payee-quote-claim");
        assertThat(published.get(0).ttl()).isEqualTo(Duration.ofMinutes(10));
    }

    @Test
    void aTransferIsCorrelatedByItsQuote_andARepeatIsNotPublishedAgain() {
        assertThat(guard.publishTransfer("quote-1", "transfer-1", Map.of())).isTrue();
        assertThat(guard.publishTransfer("quote-1", "transfer-1", Map.of())).isFalse();

        assertThat(published).containsExactly(new Published("transfer-message", "quote-1", "transfer-1", Duration.ofHours(1)));
    }

    @Test
    void otherBrokerErrorsAreNotTakenForRepeats() {
        InboundDuplicateGuard down = new InboundDuplicateGuard((name, correlationKey, messageId, ttl, variables) -> {
            throw new ClientStatusException(Status.UNAVAILABLE, null);
        }, Duration.ofMinutes(10), Duration.ofHours(1));

        assertThatThrownBy(() -> down.claimQuote("quote-1")).isInstanceOf(ClientStatusException.class);
        assertThatThrownBy(() -> down.publishTransfer("quote-1", "transfer-1", Map.of())).isInstanceOf(ClientStatusException.class);
    }
}
