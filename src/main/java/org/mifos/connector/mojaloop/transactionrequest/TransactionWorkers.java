package org.mifos.connector.mojaloop.transactionrequest;

import org.mifos.connector.mojaloop.config.DfspIds;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.camunda.zeebe.client.ZeebeClient;
import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.support.DefaultExchange;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.mojaloop.config.ZeebeProperties;
import org.mifos.connector.mojaloop.zeebe.ZeebeProcessStarter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.Map;

import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_DESTINATION;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_SOURCE;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.*;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.ORIGIN_DATE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.PARTY_LOOKUP_FSP_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TENANT_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSACTION_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.AUTH_RETRIES_LEFT_COUNT;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.PAYER_CONFIRMATION_RETRY_COUNT;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSACTION_REQUEST_RETRY_COUNT;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSACTION_STATE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_SEND_AUTH_CONFIRMATION;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_SEND_AUTH_RESPONSE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_SEND_TRANSACTION_STATE_RESPONSE;
import static org.mifos.connector.mojaloop.zeebe.ZeebeWorkers.WORKER_TRANSACTION_REQUEST;

@Component
@ConditionalOnExpression("!${mojaloop.perf-mode:false}")
public class TransactionWorkers {

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    private ZeebeClient zeebeClient;

    @Autowired
    private ProducerTemplate producerTemplate;

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ObjectMapper objectMapper;

    @Value(DfspIds.VALUE)
    private List<String> dfspids;

    private final int workerMaxJobs;

    public TransactionWorkers(ZeebeProperties zeebeProperties) {
        this.workerMaxJobs = zeebeProperties.client().evenlyAllocatedMaxJobs();
    }

    @PostConstruct
    public void setupWorkers() {
        for (String dfspId : dfspids) {
            logger.info("## generating " + WORKER_TRANSACTION_REQUEST + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_TRANSACTION_REQUEST + dfspId)
                    .handler((client, job) -> {
                        logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
                        Map<String, Object> existingVariables = job.getVariablesAsMap();
                        existingVariables.put(TRANSACTION_REQUEST_RETRY_COUNT, 1 + (Integer) existingVariables.getOrDefault(TRANSACTION_REQUEST_RETRY_COUNT, -1));

                        Exchange exchange = new DefaultExchange(camelContext);
                        exchange.setProperty(TRANSACTION_ID, existingVariables.get(TRANSACTION_ID));
                        exchange.setProperty(PARTY_LOOKUP_FSP_ID, existingVariables.get(PARTY_LOOKUP_FSP_ID));
                        exchange.setProperty(CHANNEL_REQUEST, existingVariables.get(CHANNEL_REQUEST));
                        exchange.setProperty(ORIGIN_DATE, existingVariables.get(ORIGIN_DATE));
                        exchange.setProperty(AUTH_TYPE, existingVariables.get(AUTH_TYPE));
                        exchange.setProperty(TENANT_ID, existingVariables.get(TENANT_ID));
                        producerTemplate.send("direct:send-transaction-request", exchange);

                        client.newCompleteCommand(job.getKey())
                                .variables(existingVariables)
                                .send()
                                ;
                    })
                    .name(WORKER_TRANSACTION_REQUEST + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();

            logger.info("## generating " + WORKER_SEND_AUTH_CONFIRMATION + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_SEND_AUTH_CONFIRMATION + dfspId)
                    .handler((client, job) -> {
                        logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
                        Map<String, Object> existingVariables = job.getVariablesAsMap();

                        client.newCompleteCommand(job.getKey())
                                .send()
                                ;
                    })
                    .name(WORKER_SEND_AUTH_CONFIRMATION + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();

            logger.info("## generating " + WORKER_SEND_AUTH_RESPONSE + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_SEND_AUTH_RESPONSE + dfspId)
                    .handler((client, job) -> {
                        logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
                        Map<String, Object> existingVariables = job.getVariablesAsMap();
                        existingVariables.put(PAYER_CONFIRMATION_RETRY_COUNT, 1 + (Integer) existingVariables.getOrDefault(PAYER_CONFIRMATION_RETRY_COUNT, -1));
                        existingVariables.put(AUTH_RETRIES_LEFT_COUNT, 1 + (Integer) existingVariables.getOrDefault(AUTH_RETRIES_LEFT_COUNT, -1));

                        client.newCompleteCommand(job.getKey())
                                .variables(existingVariables)
                                .send()
                                ;
                    })
                    .name(WORKER_SEND_AUTH_RESPONSE + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();

            logger.info("## generating " + WORKER_SEND_TRANSACTION_STATE_RESPONSE + "{} zeebe worker", dfspId);
            zeebeClient.newWorker()
                    .jobType(WORKER_SEND_TRANSACTION_STATE_RESPONSE + dfspId)
                    .handler((client, job) -> {
                        logger.info("Job '{}' started from process '{}' with key {}", job.getType(), job.getBpmnProcessId(), job.getKey());
                        Map<String, Object> existingVariables = job.getVariablesAsMap();
                        TransactionChannelRequestDTO channelRequest = objectMapper.readValue((String) existingVariables.get(CHANNEL_REQUEST), TransactionChannelRequestDTO.class);

                        Exchange exchange = new DefaultExchange(camelContext);
                        exchange.setProperty(TRANSACTION_ID, existingVariables.get(TRANSACTION_ID));
                        exchange.setProperty(TRANSACTION_STATE, existingVariables.get(TRANSACTION_STATE));
                        exchange.setProperty(FSPIOP_SOURCE.headerName(), channelRequest.getPayer().getPartyIdInfo().getFspId());
                        exchange.setProperty(FSPIOP_DESTINATION.headerName(), channelRequest.getPayee().getPartyIdInfo().getFspId());

                        ZeebeProcessStarter.zeebeVariablesToCamelHeaders(existingVariables, exchange,
                                HEADER_DATE,
                                HEADER_TRACEPARENT
                        );

                        producerTemplate.send("direct:send-transaction-state", exchange);

                        client.newCompleteCommand(job.getKey())
                                .send()
                                ;
                    })
                    .name(WORKER_SEND_TRANSACTION_STATE_RESPONSE + dfspId)
                    .maxJobsActive(workerMaxJobs)
                    .open();


        }
    }


}
