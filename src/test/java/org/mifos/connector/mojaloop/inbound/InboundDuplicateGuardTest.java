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
import org.mifos.connector.mojaloop.config.InboundProperties.TransferCorrelation;
import org.mifos.connector.mojaloop.inbound.InboundDuplicateGuard.Outcome;

/**
 * PHEE-565: transfer-message had no message ID, so a repeated transfer went to a second workflow waiting on the same
 * key and credited the payee again. The fake broker refuses a message whose name, correlation key and message ID are
 * already buffered, as Zeebe does.
 */
class InboundDuplicateGuardTest {

    private record Published(String name, String correlationKey, String messageId, Duration ttl) {}

    private final List<Published> published = new ArrayList<>();
    private final Set<String> buffered = new HashSet<>();

    private InboundDuplicateGuard guard(TransferCorrelation correlation) {
        return new InboundDuplicateGuard((name, correlationKey, messageId, ttl, variables) -> {
            if (!buffered.add(name + "/" + correlationKey + "/" + messageId)) {
                throw new ClientStatusException(Status.ALREADY_EXISTS, null);
            }
            published.add(new Published(name, correlationKey, messageId, ttl));
        }, correlation, Duration.ofHours(1));
    }

    @Test
    void aRepeatedTransferIsNotPublishedAgain() {
        InboundDuplicateGuard guard = guard(TransferCorrelation.QUOTE_ID);

        assertThat(guard.publishTransfer("quote-1", "tx-1", "transfer-1", Map.of())).isEqualTo(Outcome.PUBLISHED);
        assertThat(guard.publishTransfer("quote-1", "tx-1", "transfer-1", Map.of())).isEqualTo(Outcome.REPEAT);

        assertThat(published).containsExactly(new Published("transfer-message", "quote-1", "transfer-1", Duration.ofHours(1)));
    }

    @Test
    void withQuoteIdCorrelationOnlyTheTransfersOwnQuoteCanTakeIt() {
        guard(TransferCorrelation.QUOTE_ID).publishTransfer("quote-2", "tx-1", "transfer-1", Map.of());

        assertThat(published).extracting(Published::correlationKey).containsExactly("quote-2");
    }

    @Test
    void transactionIdCorrelationIsKeptForBpmnsThatStillUseIt() {
        InboundDuplicateGuard guard = guard(TransferCorrelation.TRANSACTION_ID);

        assertThat(guard.publishTransfer(null, "tx-1", "transfer-1", Map.of())).isEqualTo(Outcome.PUBLISHED);
        assertThat(guard.publishTransfer(null, "tx-1", "transfer-1", Map.of())).isEqualTo(Outcome.REPEAT);
        assertThat(published).extracting(Published::correlationKey).containsExactly("tx-1");
    }

    @Test
    void aPacketWithNoKeyIsNotPublished() {
        assertThat(guard(TransferCorrelation.QUOTE_ID).publishTransfer(null, "tx-1", "transfer-1", Map.of()))
                .isEqualTo(Outcome.NO_CORRELATION_KEY);
        assertThat(guard(TransferCorrelation.QUOTE_ID).publishTransfer(" ", "tx-1", "transfer-1", Map.of()))
                .isEqualTo(Outcome.NO_CORRELATION_KEY);
        assertThat(published).isEmpty();
    }

    @Test
    void otherBrokerErrorsAreNotTakenForRepeats() {
        InboundDuplicateGuard down = new InboundDuplicateGuard((name, correlationKey, messageId, ttl, variables) -> {
            throw new ClientStatusException(Status.UNAVAILABLE, null);
        }, TransferCorrelation.QUOTE_ID, Duration.ofHours(1));

        assertThatThrownBy(() -> down.publishTransfer("quote-1", "tx-1", "transfer-1", Map.of())).isInstanceOf(ClientStatusException.class);
    }
}
