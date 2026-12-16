package org.mifos.connector.mojaloop.inbound;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.time.Duration;
import java.util.Map;
import org.mifos.connector.mojaloop.config.InboundProperties;
import org.mifos.connector.mojaloop.zeebe.ZeebeMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Keeps a repeated inbound quote or transfer from reaching a second payee workflow (PHEE-565).
 *
 * <p>
 * Both guards use Zeebe's message uniqueness: a message whose ID is already buffered under the same name is refused
 * with {@code ALREADY_EXISTS}. That holds across connector replicas and restarts, which an in-memory set wouldn't.
 * <ul>
 * <li>A quote claims its {@code quoteId} with a {@value #QUOTE_CLAIM} message that nothing subscribes to, so it stays
 * buffered for the claim's TTL. A second {@code POST /quotes} with that {@code quoteId} within the TTL starts no
 * workflow. Mojaloop's quoting-service does forward an identical resend to the payee.</li>
 * <li>A transfer is published as {@value #TRANSFER_MESSAGE} with {@code messageId = transferId}, correlated by the
 * {@code quoteId} its ILP packet names, so only its own quote's workflow can receive it, and a copy is refused while
 * the first is buffered.</li>
 * </ul>
 */
@Component
public class InboundDuplicateGuard {

    public static final String QUOTE_CLAIM = ZeebeMessages.PAYEE_QUOTE_CLAIM;
    public static final String TRANSFER_MESSAGE = ZeebeMessages.TRANSFER_MESSAGE;

    private static final Logger logger = LoggerFactory.getLogger(InboundDuplicateGuard.class);

    /** Publishes one Zeebe message and waits for the broker's answer. */
    @FunctionalInterface
    public interface MessagePublisher {

        void publish(String name, String correlationKey, String messageId, Duration timeToLive, Map<String, Object> variables);
    }

    private final MessagePublisher publisher;
    private final Duration quoteClaimTtl;
    private final Duration transferTtl;

    @Autowired
    public InboundDuplicateGuard(ZeebeClient zeebeClient, InboundProperties properties) {
        this((name, correlationKey, messageId, ttl, variables) -> zeebeClient.newPublishMessageCommand().messageName(name)
                .correlationKey(correlationKey).messageId(messageId).timeToLive(ttl).variables(variables).send().join(),
                properties.quoteClaimTtl(), properties.transferMessageTtl());
    }

    InboundDuplicateGuard(MessagePublisher publisher, Duration quoteClaimTtl, Duration transferTtl) {
        this.publisher = publisher;
        this.quoteClaimTtl = quoteClaimTtl;
        this.transferTtl = transferTtl;
    }

    /**
     * Claims a quote ID for one payee workflow.
     *
     * @return false if the quote ID was claimed within the claim's TTL: the request is a repeat and starts nothing
     */
    public boolean claimQuote(String quoteId) {
        try {
            publisher.publish(QUOTE_CLAIM, quoteId, quoteId, quoteClaimTtl, Map.of());
            return true;
        } catch (ClientStatusException e) {
            if (e.getStatusCode() == Status.Code.ALREADY_EXISTS) {
                logger.info("Quote {} was already received; the repeat starts no second payee workflow", quoteId);
                return false;
            }
            throw e;
        }
    }

    /**
     * Hands a transfer to the payee workflow of the quote its ILP packet names.
     *
     * @return false if a transfer with this ID was already handed over within the message's TTL (a repeat; ignored)
     */
    public boolean publishTransfer(String quoteId, String transferId, Map<String, Object> variables) {
        try {
            publisher.publish(TRANSFER_MESSAGE, quoteId, transferId, transferTtl, variables);
            return true;
        } catch (ClientStatusException e) {
            if (e.getStatusCode() == Status.Code.ALREADY_EXISTS) {
                logger.info("Transfer {} was already received; the repeat is ignored", transferId);
                return false;
            }
            throw e;
        }
    }
}
