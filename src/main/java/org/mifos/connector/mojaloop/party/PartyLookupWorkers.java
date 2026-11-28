package org.mifos.connector.mojaloop.party;

import org.mifos.connector.mojaloop.config.DfspIds;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.support.DefaultExchange;
import org.mifos.connector.common.mojaloop.dto.Party;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.dto.PartySwitchResponseDTO;
import org.mifos.connector.mojaloop.config.MojaloopProperties;
import org.mifos.connector.mojaloop.config.ZeebeProperties;
import org.mifos.connector.mojaloop.properties.PartyProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;
import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.Map;
import static org.mifos.connector.common.mojaloop.type.IdentifierType.MSISDN;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_SOURCE;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.*;
import static org.mifos.connector.mojaloop.zeebe.ZeebeProcessStarter.zeebeVariablesToCamelHeaders;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.ACCOUNT_CURRENCY;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.ERROR_INFORMATION;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.INITIATOR_FSP_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.IS_RTP_REQUEST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.ORIGIN_DATE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.PARTY_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.PARTY_ID_TYPE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.PARTY_LOOKUP_RETRY_COUNT;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.PAYEE_PARTY_RESPONSE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSACTION_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_PARTY_LOOKUP_LOCAL_RESPONSE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_PARTY_LOOKUP_REQUEST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_PARTY_REGISTRATION_ORACLE;

@Component
@ConditionalOnExpression("!${mojaloop.perf-mode:false}")
public class PartyLookupWorkers {

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private ProducerTemplate producerTemplate;

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private PartyProperties partyProperties;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private PartyLookupCorrelationCache partyLookupCorrelationCache;

    @Autowired
    private PartiesResponseProcessor partiesResponseProcessor;

    @Value(DfspIds.VALUE)
    private List<String> dfspids;

    private final int workerMaxJobs;

    private final boolean isMojaloopEnabled;

    public PartyLookupWorkers(ZeebeProperties zeebeProperties, MojaloopProperties mojaloopProperties) {
        this.workerMaxJobs = zeebeProperties.client().evenlyAllocatedMaxJobs();
        this.isMojaloopEnabled = mojaloopProperties.enabled();
    }

    @PostConstruct
    public void setupWorkers() {
        // logger.info("Logging all dfspids:");
        for (String dfspId : dfspids) {
            logger.info("## generating " + WORKER_PARTY_LOOKUP_REQUEST + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_PARTY_LOOKUP_REQUEST + dfspId)
                    .handler((client, job) -> {
                        //logger.info("DEBUG Job '{}' started from process '{}' ProcessKey {} with Jobkey {}", job.getType(), job.getBpmnProcessId(), job.getProcessInstanceKey(), job.getKey());
                        Map<String, Object> existingVariables = job.getVariablesAsMap();
                        
                        existingVariables.put(PARTY_LOOKUP_RETRY_COUNT, 1 + (Integer) existingVariables.getOrDefault(PARTY_LOOKUP_RETRY_COUNT, -1));
                        logger.info("Logging existing variables:");
                        //existingVariables.forEach((key, value) -> logger.info("DEBUG LOOKUP WORKER VARS {}: {}", key, value));
                        Exchange exchange = new DefaultExchange(camelContext);
                        String transactionId = (String) existingVariables.get(TRANSACTION_ID);
                        if (isMojaloopEnabled) {
                            try {
                                // named, rather than an NPE on unboxing (PHEE-508)
                                boolean isTransactionRequest = required(existingVariables, IS_RTP_REQUEST, Boolean.class);
                                String tenantId = required(existingVariables, TENANT_ID, String.class);
                                Object channelRequest = required(existingVariables, CHANNEL_REQUEST, Object.class);
                                required(existingVariables, TRANSACTION_ID, String.class);
                                // only saved for operations to identify workflow
                                if (existingVariables.get(INITIATOR_FSP_ID) == null) {
                                    existingVariables.put(INITIATOR_FSP_ID, partyProperties.getPartyByTenant(tenantId).getFspId());
                                }
                                exchange.setProperty(TRANSACTION_ID, transactionId);
                                exchange.setProperty(CHANNEL_REQUEST, channelRequest);
                                exchange.setProperty(ORIGIN_DATE, existingVariables.get(ORIGIN_DATE));
                                exchange.setProperty(IS_RTP_REQUEST, isTransactionRequest);
                                exchange.setProperty(TENANT_ID, tenantId);
                                producerTemplate.send("direct:send-party-lookup", exchange);
                                Exception failure = routeFailure(exchange);
                                if (failure != null) {
                                    lookupFailed(exchange, transactionId, failure);
                                }
                            } catch (RuntimeException e) {
                                lookupFailed(exchange, transactionId, e);
                            }
                        } else {
                            PartyIdInfo partyIdInfo = new PartyIdInfo(MSISDN, "27710305999", null, "in03tn05");
                            Party party = new Party(partyIdInfo, null, null, null);
                            PartySwitchResponseDTO response = new PartySwitchResponseDTO(party);
                            exchange.getIn().setBody(response);
                            exchange.setProperty(CACHED_TRANSACTION_ID, existingVariables.get(TRANSACTION_ID));
                            producerTemplate.send("direct:parties-step4", exchange);
                        }

                        client.newCompleteCommand(job.getKey())
                                .variables(existingVariables)
                                .send()
                        ;
                    })
                    .name(WORKER_PARTY_LOOKUP_REQUEST + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();

            logger.info("## generating " + WORKER_PARTY_LOOKUP_LOCAL_RESPONSE + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_PARTY_LOOKUP_LOCAL_RESPONSE + dfspId)
                    .handler((client, job) -> {
                        logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
                        Map<String, Object> existingVariables = job.getVariablesAsMap();
                        Exchange exchange = new DefaultExchange(camelContext);
                        Object errorInformation = existingVariables.get(ERROR_INFORMATION);

                        zeebeVariablesToCamelHeaders(existingVariables, exchange,
                                FSPIOP_SOURCE.headerName(),
                                HEADER_TRACEPARENT,
                                HEADER_DATE
                        );
                        if (errorInformation != null) {
                            exchange.setProperty(ERROR_INFORMATION, errorInformation);
                            exchange.setProperty(PARTY_ID_TYPE, existingVariables.get(PARTY_ID_TYPE));
                            exchange.setProperty(PARTY_ID, existingVariables.get(PARTY_ID));

                            logger.info("Error info: {}", objectMapper.writeValueAsString(errorInformation));
                            producerTemplate.send("direct:send-parties-error-response", exchange);
                        } else {
                            exchange.setProperty(PAYEE_PARTY_RESPONSE, existingVariables.get(PAYEE_PARTY_RESPONSE));
                            exchange.setProperty(HOST, existingVariables.get("X-Lookup-Callback-Url"));
                            producerTemplate.send("direct:send-parties-response", exchange);
                        }
                        // the answer to the switch didn't go: fail the job (Zeebe retries, then raises an incident)
                        // rather than report it sent (PHEE-508)
                        Exception failure = routeFailure(exchange);
                        if (failure != null) {
                            failJob(client, job, "Could not send the party lookup response to the switch", failure);
                            return;
                        }
                        client.newCompleteCommand(job.getKey())
                                .send()
                        ;
                    })
                    .name(WORKER_PARTY_LOOKUP_LOCAL_RESPONSE + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();

            logger.info("## generating " + WORKER_PARTY_REGISTRATION_ORACLE + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_PARTY_REGISTRATION_ORACLE + dfspId)
                    .handler((client, job) -> {
                        logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
                        Map<String, Object> existingVariables = job.getVariablesAsMap();

                        Exchange exchange = new DefaultExchange(camelContext);
                        exchange.setProperty(PARTY_ID_TYPE, existingVariables.get(PARTY_ID_TYPE));
                        exchange.setProperty(PARTY_ID, existingVariables.get(PARTY_ID));
                        exchange.setProperty(TENANT_ID, existingVariables.get(TENANT_ID));
                        exchange.setProperty(ACCOUNT_CURRENCY, existingVariables.get(ACCOUNT_CURRENCY));
                        producerTemplate.send("direct:register-party-identifier-in-oracle", exchange);
                        Exception failure = routeFailure(exchange);
                        if (failure != null) {
                            // it was reported as registered (PHEE-508)
                            failJob(client, job, "Could not register the party in the oracle", failure);
                            return;
                        }

                        client.newCompleteCommand(job.getKey())
                                .send()
                        ;

                        logger.info("Job '{}' completed from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
                    })
                    .name(WORKER_PARTY_REGISTRATION_ORACLE + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();
        }
    }

    /**
     * The exception a route threw. ErrorHandlerRouteBuilder marks every exception handled, so after
     * {@code producerTemplate.send} it's only in {@link Exchange#EXCEPTION_CAUGHT}: the workers didn't see it and
     * completed their job as if the route had worked (PHEE-508).
     */
    static Exception routeFailure(Exchange exchange) {
        Exception exception = exchange.getException();
        return exception != null ? exception : exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
    }

    static <T> T required(Map<String, Object> variables, String name, Class<T> type) {
        Object value = variables.get(name);
        if (value == null) {
            throw new IllegalArgumentException("Job variable " + name + " is missing");
        }
        if (!type.isInstance(value)) {
            throw new IllegalArgumentException("Job variable " + name + " is a " + value.getClass().getSimpleName() + ", not a "
                    + type.getSimpleName());
        }
        return type.cast(value);
    }

    /**
     * The lookup couldn't be sent: every transaction waiting on it (this one, and any coalesced onto the same request)
     * gets the party-lookup message with partyLookupFailed, so the payer flow fails now rather than at its timer. The
     * waiter is removed, so the next lookup of the identifier goes out instead of being told one is already pending.
     */
    void lookupFailed(Exchange exchange, String transactionId, Exception failure) {
        logger.error("Party lookup for transaction {} could not be sent: {}", transactionId, failure.toString());
        java.util.Set<String> transactionIds = new java.util.LinkedHashSet<>();
        String waiterKey = exchange.getProperty(org.mifos.connector.mojaloop.camel.config.CamelProperties.PARTY_LOOKUP_WAITER_KEY,
                String.class);
        boolean alreadyPending = Boolean.TRUE.equals(
                exchange.getProperty(org.mifos.connector.mojaloop.camel.config.CamelProperties.PARTY_LOOKUP_ALREADY_PENDING, Boolean.class));
        if (waiterKey != null && !alreadyPending) {
            transactionIds.addAll(partyLookupCorrelationCache.resolveWaiters(waiterKey));
        }
        if (transactionId != null) {
            transactionIds.add(transactionId);
        }
        Exchange failed = new DefaultExchange(camelContext);
        failed.setProperty(org.mifos.connector.mojaloop.zeebe.ZeebeVariables.PARTY_LOOKUP_FAILED, true);
        failed.getIn().setBody(org.mifos.connector.common.camel.ErrorHandlerRouteBuilder
                .createError("1000", "The party lookup could not be sent: " + failure.getClass().getSimpleName()).toString());
        for (String id : transactionIds) {
            failed.setProperty(CACHED_TRANSACTION_ID, id);
            partiesResponseProcessor.process(failed);
        }
    }

    private void failJob(io.camunda.zeebe.client.api.worker.JobClient client, io.camunda.zeebe.client.api.response.ActivatedJob job,
            String what, Exception failure) {
        logger.error("{} (job {}): {}", what, job.getKey(), failure.toString());
        client.newFailCommand(job.getKey()).retries(Math.max(job.getRetries() - 1, 0)).errorMessage(what + ": " + failure).send();
    }
}
