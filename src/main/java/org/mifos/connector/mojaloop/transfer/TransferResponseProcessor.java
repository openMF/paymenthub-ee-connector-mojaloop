package org.mifos.connector.mojaloop.transfer;

import io.camunda.zeebe.client.ZeebeClient;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.mifos.connector.common.mojaloop.dto.TransferSwitchResponseDTO;
import org.mifos.connector.common.mojaloop.type.TransferState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.CACHED_TRANSACTION_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.ERROR_INFORMATION;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.SWITCH_TRANSFER_STATE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSFER_FAILED;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSFER_OUTCOME;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSFER_STATE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeMessages.TRANSFER_RESPONSE;

/**
 * Publishes the switch's answer about a transfer (to the prepare or to the status query) as the
 * {@code transfer-response} message, with the switch-neutral {@code transferOutcome}.
 */
@Component
public class TransferResponseProcessor implements Processor {

    private static final Logger logger = LoggerFactory.getLogger(TransferResponseProcessor.class);

    @Autowired(required = false)
    private ZeebeClient zeebeClient;

    @Autowired
    private TransferQueryTracker queryTracker;

    @Override
    public void process(Exchange exchange) {
        String transactionId = exchange.getProperty(CACHED_TRANSACTION_ID, String.class);
        Map<String, Object> variables = variablesFor(exchange, queryTracker.hasOpenQuery(transactionId));

        if(zeebeClient != null) {
            zeebeClient.newPublishMessageCommand()
                    .messageName(TRANSFER_RESPONSE)
                    .correlationKey(transactionId)
                    .timeToLive(Duration.ofMillis(30000))
                    .variables(variables)
                    .send();
        } else {
            logger.error("No Zeebe client, transfer response for {} dropped: {}", transactionId, variables);
        }
    }

    /**
     * @param statusQueryOpen whether a status query for this transfer is outstanding, so that an error callback
     *        answers the query rather than the prepare
     */
    static Map<String, Object> variablesFor(Exchange exchange, boolean statusQueryOpen) {
        String transactionId = exchange.getProperty(CACHED_TRANSACTION_ID, String.class);
        Map<String, Object> variables = new HashMap<>();
        Object isPayeeTransferFailed = exchange.getProperty(TRANSFER_FAILED);
        if (isPayeeTransferFailed != null && (boolean) isPayeeTransferFailed) {
            String error = exchange.getIn().getBody(String.class);
            variables.put(ERROR_INFORMATION, error);
            variables.put(TRANSFER_FAILED, true);
            TransferOutcome outcome = TransferOutcome.fromSwitchError(statusQueryOpen);
            variables.put(TRANSFER_OUTCOME, outcome.name());
            if (statusQueryOpen) {
                logger.warn("Transfer {}: error answering the status query, outcome PENDING (not final): {}", transactionId, error);
            } else {
                logger.info("Transfer {}: error from the switch, outcome REJECTED: {}", transactionId, error);
            }
            return variables;
        }

        TransferSwitchResponseDTO response = exchange.getIn().getBody(TransferSwitchResponseDTO.class);
        TransferState state = response == null ? null : response.getTransferState();
        String fulfilment = response == null ? null : response.getFulfilment();
        TransferOutcome outcome = TransferOutcome.fromSwitchAnswer(state, fulfilment);
        String stateName = state == null ? null : state.name();

        variables.put(SWITCH_TRANSFER_STATE, stateName);
        variables.put(TRANSFER_STATE, stateName);
        variables.put(TRANSFER_FAILED, false);
        variables.put(TRANSFER_OUTCOME, outcome.name());
        if (state == TransferState.COMMITTED && outcome != TransferOutcome.COMMITTED) {
            logger.warn("Transfer {}: switch reported COMMITTED without a fulfilment, outcome PENDING "
                    + "(FSPIOP requires a fulfilment on a committed transfer)", transactionId);
        } else {
            logger.info("Transfer {}: switch state {}, outcome {}", transactionId, stateName, outcome);
        }
        return variables;
    }
}
