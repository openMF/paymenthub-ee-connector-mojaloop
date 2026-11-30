package org.mifos.connector.mojaloop.quote;

import org.mifos.connector.mojaloop.config.DfspIds;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.mifos.connector.mojaloop.ilp.IlpConditionHandlerImpl;
import io.camunda.zeebe.client.ZeebeClient;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.support.DefaultExchange;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.FspMoneyData;
import org.mifos.connector.common.mojaloop.dto.QuoteSwitchResponseDTO;
import org.mifos.connector.mojaloop.config.MojaloopProperties;
import org.mifos.connector.mojaloop.config.SwitchProperties;
import org.mifos.connector.mojaloop.config.ZeebeProperties;
import org.mifos.connector.mojaloop.zeebe.JobFailures;
import org.mifos.connector.mojaloop.zeebe.ZeebeProcessStarter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;
import jakarta.annotation.PostConstruct;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_DESTINATION;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_SOURCE;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.HEADER_DATE;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.HEADER_TRACEPARENT;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.HOST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.ERROR_INFORMATION;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.LOCAL_QUOTE_RESPONSE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.ORIGIN_DATE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.PARTY_LOOKUP_FSP_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.QUOTE_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.QUOTE_SWITCH_REQUEST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TIMEOUT_QUOTE_RETRY_COUNT;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSACTION_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_PAYEE_QUOTE_RESPONSE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_QUOTE;

@Component
@ConditionalOnExpression("!${mojaloop.perf-mode:false}")
public class QuoteWorkers {

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private ProducerTemplate producerTemplate;

    @Autowired
    private CamelContext camelContext;

    @Value(DfspIds.VALUE)
    private List<String> dfspids;

    private final int workerMaxJobs;

    private final boolean isMojaloopEnabled;

    private final String quoteHost;

    @Autowired
    private ObjectMapper objectMapper;

    public QuoteWorkers(ZeebeProperties zeebeProperties, MojaloopProperties mojaloopProperties, SwitchProperties switchProperties) {
        this.workerMaxJobs = zeebeProperties.client().evenlyAllocatedMaxJobs();
        this.isMojaloopEnabled = mojaloopProperties.enabled();
        this.quoteHost = switchProperties.quotesHost();
    }

    @PostConstruct
    public void setupWorkers() {
        for (String dfspId : dfspids) {
            logger.info("## generating " + WORKER_QUOTE + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_QUOTE + dfspId)
                    .handler((client, job) -> {
                        logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());

                        Map<String, Object> existingVariables = job.getVariablesAsMap();
                        existingVariables.put(TIMEOUT_QUOTE_RETRY_COUNT, 1 + (Integer) existingVariables.getOrDefault(TIMEOUT_QUOTE_RETRY_COUNT, -1));
                        Object quoteId = existingVariables.get(QUOTE_ID);
                        String transactionId = (String) existingVariables.get(TRANSACTION_ID);
                        if (quoteId == null) {
                            quoteId = UUID.randomUUID().toString();
                            existingVariables.put(QUOTE_ID, quoteId);
                        }

                        Exchange exchange = new DefaultExchange(camelContext);
                        if (isMojaloopEnabled) {
                            exchange.setProperty(TRANSACTION_ID, transactionId);
                            exchange.setProperty(CHANNEL_REQUEST, existingVariables.get(CHANNEL_REQUEST));
                            exchange.setProperty(ORIGIN_DATE, existingVariables.get(ORIGIN_DATE));
                            exchange.setProperty(PARTY_LOOKUP_FSP_ID, existingVariables.get(PARTY_LOOKUP_FSP_ID));
                            exchange.setProperty(TENANT_ID, existingVariables.get(TENANT_ID));
                            exchange.setProperty(QUOTE_ID, quoteId);
                            producerTemplate.send("direct:send-quote", exchange);
                            // the quote didn't go: retry the job with a backoff rather than wait out the quote timer
                            // (PHEE-508, as PHEE-508 for party lookup). On the last attempt the job completes, and the
                            // quote timer and its retry count send the error to the channel, as before.
                            Exception failure = JobFailures.routeFailure(exchange);
                            if (failure != null && JobFailures.retryUnlessLastAttempt(client, job,
                                    "Could not send the quote for transaction " + transactionId, failure, logger)) {
                                return;
                            }
                        } else {
                            TransactionChannelRequestDTO channelRequest = objectMapper.readValue((String) existingVariables.get(CHANNEL_REQUEST), TransactionChannelRequestDTO.class);
                            QuoteSwitchResponseDTO response = new QuoteSwitchResponseDTO();
                            response.setTransferAmount(channelRequest.getAmount());
                            response.setPayeeFspFee(new FspMoneyData(new BigDecimal("0.5"), channelRequest.getAmount().getCurrency()).toMoneyData());
                            response.setPayeeFspCommission(new FspMoneyData(new BigDecimal("0.5"), channelRequest.getAmount().getCurrency()).toMoneyData());
                            response.setExpiration("never");
                            response.setIlpPacket("ilp");
                            response.setCondition("condition");

                            exchange.getIn().setBody(response);
                            exchange.getIn().setHeader(QUOTE_ID, quoteId);
                        
                            producerTemplate.send("direct:quotes-step4", exchange);
                        }

                        client.newCompleteCommand(job.getKey())
                                .variables(existingVariables)
                                .send()
                                ;
                    })
                    .name(WORKER_QUOTE + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();

            logger.info("## generating " + WORKER_PAYEE_QUOTE_RESPONSE + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_PAYEE_QUOTE_RESPONSE + dfspId)
                    .handler((client, job) -> {
                        Map<String, Object> existingVariables = job.getVariablesAsMap();

                        Exchange exchange = new DefaultExchange(camelContext);
                        exchange.getIn().setBody(existingVariables.get(QUOTE_SWITCH_REQUEST));
                        Object quoteId = existingVariables.get(QUOTE_ID);
                        exchange.setProperty(QUOTE_ID, UUID.randomUUID().toString());
                        Object errorInformation = existingVariables.get(ERROR_INFORMATION);
                        if (errorInformation == null) {
                            // an amount the ILP packet can't carry exactly is refused to the payer as a validation
                            // error; building the answer would only fail and retry until the payer's quote timed out
                            errorInformation = amountRefusal(existingVariables.get(QUOTE_SWITCH_REQUEST), objectMapper);
                        }
                        if (errorInformation != null) {
                            ZeebeProcessStarter.zeebeVariablesToCamelHeaders(existingVariables, exchange,
                                    FSPIOP_SOURCE.headerName(),
                                    FSPIOP_DESTINATION.headerName(),
                                    HEADER_DATE,
                                    HEADER_TRACEPARENT
                            );

                            exchange.setProperty(ERROR_INFORMATION, errorInformation);

                            producerTemplate.send("direct:send-quote-error-to-switch", exchange);
                        } else {
                            ZeebeProcessStarter.zeebeVariablesToCamelHeaders(existingVariables, exchange,
                                    FSPIOP_SOURCE.headerName(),
                                    FSPIOP_DESTINATION.headerName(),
                                    HEADER_DATE,
                                    HEADER_TRACEPARENT,
                                    LOCAL_QUOTE_RESPONSE
                            );
                            exchange.setProperty(HOST, quoteHost);
                            producerTemplate.send("direct:send-quote-to-switch", exchange);
                        }
                        Exception failure = JobFailures.routeFailure(exchange);
                        // the payer's quote timer ends the payment if the answer never goes, so the last attempt completes
                        if (failure != null && JobFailures.retryUnlessLastAttempt(client, job,
                                "Could not send the payee's quote answer to the switch", failure, logger)) {
                            return;
                        }
                        client.newCompleteCommand(job.getKey())
                                .send()
                                ;
                    })
                    .name(WORKER_PAYEE_QUOTE_RESPONSE + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();
        }
    }

    /**
     * The FSPIOP error (3100, generic validation error) for a quote request whose amount the ILP packet can't carry
     * exactly (PHEE-532), or null when it can. A request that can't be read is left to the answer's own path.
     */
    static String amountRefusal(Object quoteSwitchRequest, ObjectMapper mapper) {
        if (quoteSwitchRequest == null) {
            return null;
        }
        try {
            JsonNode amount = (quoteSwitchRequest instanceof String text ? mapper.readTree(text) : mapper.valueToTree(quoteSwitchRequest))
                    .path("amount");
            String refusal = IlpConditionHandlerImpl.ilpAmountRefusal(amount.path("amount").asText(null), amount.path("currency").asText(null));
            if (refusal == null) {
                return null;
            }
            ObjectNode error = mapper.createObjectNode();
            error.putObject("errorInformation").put("errorCode", "3100").put("errorDescription", "Generic validation error: " + refusal);
            return mapper.writeValueAsString(error);
        } catch (Exception e) {
            return null;
        }
    }
}
