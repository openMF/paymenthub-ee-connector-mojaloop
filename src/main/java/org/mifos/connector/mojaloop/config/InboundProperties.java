package org.mifos.connector.mojaloop.config;

import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * How long this connector, as payee, remembers an inbound quote or transfer so that a repeat is ignored (PHEE-565):
 * {@code mojaloop.inbound.*}.
 *
 * @param quoteClaimTtl
 *            how long a {@code quoteId} stays claimed. A repeated {@code POST /quotes} within it starts no second
 *            payee workflow. Make it longer than the quote's lifetime at the switch.
 * @param transferMessageTtl
 *            how long a transfer stays buffered for its payee workflow, and a repeat with its {@code transferId} is
 *            refused
 */
@Validated
@ConfigurationProperties(prefix = "mojaloop.inbound")
public record InboundProperties(@NotNull Duration quoteClaimTtl, @NotNull Duration transferMessageTtl) {
}
