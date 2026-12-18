package org.mifos.connector.mojaloop.inbound;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.command.ClientStatusException;
import io.grpc.Status;
import java.time.Duration;
import java.util.Map;
import org.mifos.connector.mojaloop.config.InboundProperties;
import org.mifos.connector.mojaloop.config.InboundProperties.TransferCorrelation;
import org.mifos.connector.mojaloop.zeebe.ZeebeMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Hands an inbound transfer to its payee workflow, once (PHEE-565).
 *
 * <p>
 * {@code transfer-message} is published with {@code messageId = transferId}. Zeebe refuses a message whose name,
 * correlation key and message ID are already buffered ({@code ALREADY_EXISTS}), and that holds across connector
 * replicas and restarts. So a repeat of the transfer is refused for the message's TTL instead of going to a second
 * workflow waiting on the same key (a resent quote, which Mojaloop's quoting-service forwards, leaves two).
 *
 * <p>
 * The correlation key is the quoteId the ILP packet names ({@link TransferCorrelation#QUOTE_ID}), so only the
 * workflow of the transfer's own quote can take it, or the ILP transactionId, as before.
 */
@Component
public class InboundDuplicateGuard {

    private static final Logger logger = LoggerFactory.getLogger(InboundDuplicateGuard.class);

    /** Publishes one Zeebe message and waits for the broker's answer. */
    @FunctionalInterface
    public interface MessagePublisher {

        void publish(String name, String correlationKey, String messageId, Duration timeToLive, Map<String, Object> variables);
    }

    /** What became of an inbound transfer. */
    public enum Outcome {
        /** Handed to the payee workflow. */
        PUBLISHED,
        /** A repeat of a transfer already handed over; ignored. */
        REPEAT,
        /** Its ILP packet has no key to correlate by; nothing was published. */
        NO_CORRELATION_KEY
    }

    private final MessagePublisher publisher;
    private final TransferCorrelation correlation;
    private final Duration transferTtl;

    @Autowired
    public InboundDuplicateGuard(ZeebeClient zeebeClient, InboundProperties properties) {
        this((name, correlationKey, messageId, ttl, variables) -> zeebeClient.newPublishMessageCommand().messageName(name)
                .correlationKey(correlationKey).messageId(messageId).timeToLive(ttl).variables(variables).send().join(),
                properties.transferCorrelation(), properties.transferMessageTtl());
    }

    InboundDuplicateGuard(MessagePublisher publisher, TransferCorrelation correlation, Duration transferTtl) {
        this.publisher = publisher;
        this.correlation = correlation;
        this.transferTtl = transferTtl;
    }

    /**
     * Publishes {@code transfer-message} for an inbound transfer.
     *
     * @param quoteId
     *            the quoteId in the transfer's ILP packet
     * @param transactionId
     *            the transactionId in the transfer's ILP packet
     */
    public Outcome publishTransfer(String quoteId, String transactionId, String transferId, Map<String, Object> variables) {
        String key = correlation == TransferCorrelation.QUOTE_ID ? quoteId : transactionId;
        if (key == null || key.isBlank()) {
            logger.error("Transfer {}: its ILP packet has no {}, so no payee workflow can take it", transferId, correlation);
            return Outcome.NO_CORRELATION_KEY;
        }
        try {
            publisher.publish(ZeebeMessages.TRANSFER_MESSAGE, key, transferId, transferTtl, variables);
            return Outcome.PUBLISHED;
        } catch (ClientStatusException e) {
            if (e.getStatusCode() == Status.Code.ALREADY_EXISTS) {
                logger.info("Transfer {} was already received; the repeat is ignored", transferId);
                return Outcome.REPEAT;
            }
            throw e;
        }
    }
}
