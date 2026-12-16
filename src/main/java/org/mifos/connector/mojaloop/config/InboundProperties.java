package org.mifos.connector.mojaloop.config;

import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * How this connector, as payee, hands an inbound transfer to its payee workflow (PHEE-565): {@code mojaloop.inbound.*}.
 *
 * @param transferCorrelation
 *            the key {@code transfer-message} is correlated by, which must match the payee BPMN's subscription.
 *            {@code QUOTE_ID}: the quoteId in the transfer's ILP packet, so only the workflow of the transfer's own
 *            quote can take it (needs a BPMN subscribed with {@code =quoteId}). {@code TRANSACTION_ID}: the ILP
 *            transactionId, which every quote of the transaction shares, as before PHEE-565; the default, because it
 *            works with existing BPMNs
 * @param transferMessageTtl
 *            how long a transfer stays buffered for its payee workflow; a repeat with its {@code transferId} is refused
 *            for that long
 */
@Validated
@ConfigurationProperties(prefix = "mojaloop.inbound")
public record InboundProperties(@NotNull TransferCorrelation transferCorrelation, @NotNull Duration transferMessageTtl) {

    /** What {@code transfer-message} is correlated by. */
    public enum TransferCorrelation {
        QUOTE_ID, TRANSACTION_ID
    }
}
