package org.mifos.connector.mojaloop.transfer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ilp.conditions.models.pdp.Transaction;
import io.camunda.zeebe.client.ZeebeClient;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.Processor;
import org.mifos.connector.common.camel.ErrorHandlerRouteBuilder;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.*;
import org.mifos.connector.common.mojaloop.type.TransferState;
import org.mifos.connector.common.util.ContextUtil;
import org.mifos.connector.mojaloop.camel.trace.AddTraceHeaderProcessor;
import org.mifos.connector.mojaloop.config.MojaloopProperties;
import org.mifos.connector.mojaloop.config.SwitchProperties;
import org.mifos.connector.mojaloop.ilp.Ilp;
import org.mifos.connector.mojaloop.ilp.IlpBuilder;
import org.mifos.connector.mojaloop.inbound.InboundDuplicateGuard;
import org.mifos.connector.mojaloop.util.MojaloopUtil;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_DESTINATION;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_SOURCE;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.*;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.CHANNEL_REQUEST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.ERROR_INFORMATION;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.SWITCH_TRANSFER_REQUEST;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSACTION_ID;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.TRANSFER_FAILED;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Component
public class TransferRoutes extends ErrorHandlerRouteBuilder {
    private Logger logger = LoggerFactory.getLogger(this.getClass());

    private final boolean mojaPerfMode;

    private final int mojaPerfRespDelay;

    private final String transferHost;

    @Autowired
    private IlpBuilder ilpBuilder;

    @Autowired
    private Processor pojoToString;

    @Autowired(required = false)
    private ZeebeClient zeebeClient;

    @Autowired
    private MojaloopUtil mojaloopUtil;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private AddTraceHeaderProcessor addTraceHeaderProcessor;

    @Autowired
    private TransferResponseProcessor transferResponseProcessor;

    @Autowired
    private TransferExpiryPolicy expiryPolicy;

    /** Exchange property: the expiry (UTC LocalDateTime) the prepare is sent with. */
    public static final String TRANSFER_EXPIRATION_UTC = "transferExpirationUtc";

    private final InboundDuplicateGuard inboundDuplicateGuard;

    /** Exchange property: the inbound transfer's ILP packet has no key to correlate it to a payee workflow. */
    static final String NO_CORRELATION_KEY = "inboundTransferNoCorrelationKey";

    public TransferRoutes(MojaloopProperties mojaloopProperties, SwitchProperties switchProperties,
            InboundDuplicateGuard inboundDuplicateGuard) {
        super.configure();
        this.inboundDuplicateGuard = inboundDuplicateGuard;
        this.mojaPerfMode = mojaloopProperties.perfMode();
        this.mojaPerfRespDelay = mojaloopProperties.perfRespDelay();
        this.transferHost = switchProperties.transfersHost();
    }

    @Override
    public void configure() {
        //@formatter:off
        from("rest:POST:/switch/transfers")
                .setProperty(SWITCH_TRANSFER_REQUEST, bodyAs(String.class))
                .setProperty(CLASS_TYPE, constant(TransferSwitchRequestDTO.class))
                .to("direct:body-unmarshling")
                .choice()
                    .when(e -> mojaPerfMode)
                        .wireTap("direct:send-delayed-transfer-dummy-response")
                    .endChoice()
                    .otherwise()
                        .process(exchange -> {
                            
                            TransferSwitchRequestDTO request = exchange.getIn().getBody(TransferSwitchRequestDTO.class);
                            Ilp ilp = ilpBuilder.parse(request.getIlpPacket(), request.getCondition());

                            Map<String, Object> variables = new HashMap<>();
                            variables.put(SWITCH_TRANSFER_REQUEST, exchange.getProperty(SWITCH_TRANSFER_REQUEST));
                            String transactionId = ilp.getTransaction().getTransactionId();
                            exchange.setProperty(TRANSACTION_ID, transactionId);
                            variables.put(TRANSACTION_ID, transactionId);
                            variables.put(FSPIOP_SOURCE.headerName(), request.getPayeeFsp());
                            variables.put(FSPIOP_DESTINATION.headerName(), request.getPayerFsp());
                            variables.put(HEADER_DATE, exchange.getIn().getHeader(HEADER_DATE));
                            variables.put(HEADER_TRACEPARENT, exchange.getIn().getHeader(HEADER_TRACEPARENT));
                            if(exchange.getIn().getHeader("X-Transfer-Callback-Url")!=null) {
                                variables.put("X-Transfer-Callback-Url", exchange.getIn().getHeader("X-Transfer-Callback-Url"));
                            }
                            else {
                                variables.put("X-Transfer-Callback-Url", transferHost);
                            }

                            // PHEE-565: a repeat of this transferId is refused, and with QUOTE_ID correlation only
                            // this transfer's own quote workflow can take it
                            InboundDuplicateGuard.Outcome outcome = inboundDuplicateGuard.publishTransfer(
                                    ilp.getTransaction().getQuoteId(), transactionId, request.getTransferId(), variables);
                            if (outcome == InboundDuplicateGuard.Outcome.NO_CORRELATION_KEY) {
                                // tell the payer now, rather than leave its funds reserved until expiry
                                exchange.setProperty(NO_CORRELATION_KEY, true);
                                exchange.setProperty(TRANSACTION_ID, request.getTransferId());
                                exchange.setProperty(ERROR_INFORMATION, objectMapper.writeValueAsString(Map.of("errorInformation",
                                        Map.of("errorCode", "3100", "errorDescription",
                                                "Generic validation error: the ILP packet doesn't identify the quote"))));
                            }
                        })
                    .endChoice()
                .end()
                .filter(exchangeProperty(NO_CORRELATION_KEY).isEqualTo(true))
                    .setBody(exchangeProperty(SWITCH_TRANSFER_REQUEST))
                    .to("direct:send-transfer-error-to-switch")
                .end()
                .log(LoggingLevel.INFO, "######## SWITCH -> PAYEE - forward transfer request ${exchangeProperty."+TRANSACTION_ID+"} - XFER STEP 2")
                .setBody(constant(null))
                .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(202));
        //@formatter:on

        // Note this PATCH callback from vNext seems to be a difference with vNext 
        //           the old vNow seemed to use a put here as indicated by existing phee mojaloop connector code 
        //           it seems fine and reliable but it does seem to be a difference
        from("rest:PATCH:/switch/transfers/{"+TRANSACTION_ID+"}")
                .setProperty(CLASS_TYPE, constant(TransferSwitchResponseDTO.class))
                .to("direct:body-unmarshling")
                .process(e -> e.setProperty(CACHED_TRANSACTION_ID, e.getIn().getHeader(TRANSACTION_ID, String.class)))
                .to("direct:transfers-step4");

        from("rest:PUT:/switch/transfers/{"+TRANSACTION_ID+"}")
                .setProperty(CLASS_TYPE, constant(TransferSwitchResponseDTO.class))
                .to("direct:body-unmarshling")
                .process(e -> e.setProperty(CACHED_TRANSACTION_ID, e.getIn().getHeader(TRANSACTION_ID, String.class)))
                .to("direct:transfers-step4");

        from("direct:transfers-step4")
                .log(LoggingLevel.INFO, "######## SWITCH -> PAYER - response for transfer request ${header."+TRANSACTION_ID+"} - XFER STEP 4")
                .process(transferResponseProcessor)
                .setBody(constant(null))
                .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200));

        from("rest:PUT:/switch/transfers/{"+TRANSACTION_ID+"}/error")
                .log(LoggingLevel.ERROR, "######## SWITCH -> PAYER - transfer error ${header."+TRANSACTION_ID+"}")
                .process(e -> e.setProperty(CACHED_TRANSACTION_ID, e.getIn().getHeader(TRANSACTION_ID, String.class)))
                .setProperty(TRANSFER_FAILED, constant(true))
                .process(transferResponseProcessor)
                .setBody(constant(null))
                .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200));

        from("direct:send-transfer-error-to-switch")
                .id("send-transfer-error-to-switch")
                .setProperty(CLASS_TYPE, constant(TransferSwitchRequestDTO.class))
                .to("direct:body-unmarshling")
                .process(e -> {
                    TransferSwitchRequestDTO request = e.getIn().getBody(TransferSwitchRequestDTO.class);
                    mojaloopUtil.setTransferHeadersResponse(e, ilpBuilder.parse(request.getIlpPacket(), request.getCondition()).getTransaction());
                    e.getIn().setBody(e.getProperty(ERROR_INFORMATION));
                })
                .setHeader(Exchange.HTTP_METHOD, constant("PUT"))
                .setProperty(HOST, simple("{{switch.transfers-host}}"))
                .setProperty(ENDPOINT, simple("transfers/${exchangeProperty."+TRANSACTION_ID+"}/error"))
                .to("direct:external-api-call");

        from("direct:send-delayed-transfer-dummy-response")
                .delay(mojaPerfRespDelay)
                .process(e -> {
                    TransferSwitchRequestDTO transactionRequest = e.getIn().getBody(TransferSwitchRequestDTO.class);
                    Ilp ilp = ilpBuilder.parse(transactionRequest.getIlpPacket(), transactionRequest.getCondition());
                    e.setProperty(TRANSACTION_ID, ilp.getTransaction().getTransactionId());
                    e.getIn().setBody(objectMapper.writeValueAsString(transactionRequest));
                })
                .to("direct:send-transfer-to-switch");

        from("direct:send-transfer-to-switch")
                .log(LoggingLevel.INFO, "######## PAYEE -> SWITCH - transfer response ${exchangeProperty."+TRANSACTION_ID+"} - XFER STEP 3")
                .setProperty(CLASS_TYPE, constant(TransferSwitchRequestDTO.class))
                .to("direct:body-unmarshling")
                .process(exchange -> {
                    TransferSwitchRequestDTO request = exchange.getIn().getBody(TransferSwitchRequestDTO.class);
                    Ilp ilp = ilpBuilder.parse(request.getIlpPacket(), request.getCondition());

                    TransferSwitchResponseDTO response = new TransferSwitchResponseDTO(
                            // parse() carries no fulfilment, so this used to send none (PHEE-476)
                            ilpBuilder.fulfilmentFor(request.getIlpPacket(), request.getCondition()),
                            ContextUtil.parseMojaDate(exchange.getIn().getHeader(HEADER_DATE, String.class)), // there is a validation at fulfiltransfer: completedTimestamp.getTime() > now.getTime() + maxCallbackTimeLagDilation(200ms by default)
                            TransferState.COMMITTED,
                            null);

                    exchange.getIn().setBody(response);
                    mojaloopUtil.setTransferHeadersResponse(exchange, ilp.getTransaction());
                })
                .process(pojoToString)
                .log(LoggingLevel.DEBUG, "Transfer response from payee: ${body}")
                .setHeader(Exchange.HTTP_METHOD, constant("PUT"))
                .setProperty(HOST, simple("{{switch.transfers-host}}"))
                .setProperty(ENDPOINT, simple("transfers/${exchangeProperty." + TRANSACTION_ID + "}"))
                .to("direct:external-api-call");

        // Status query (PHEE-477). The switch answers asynchronously with PUT /transfers/{id} or PUT .../error,
        // which the routes above publish as transfer-response like the answer to the prepare.
        from("direct:query-transfer")
                .id("query-transfer")
                .log(LoggingLevel.INFO, "######## PAYER -> SWITCH - transfer status query ${exchangeProperty."+TRANSACTION_ID+"}")
                .setProperty(CLASS_TYPE, constant(QuoteSwitchResponseDTO.class))
                .to("direct:body-unmarshling")
                .process(exchange -> {
                    QuoteSwitchResponseDTO quoteResponse = exchange.getIn().getBody(QuoteSwitchResponseDTO.class);
                    Transaction transaction = ilpBuilder.parse(quoteResponse.getIlpPacket(), quoteResponse.getCondition()).getTransaction();
                    // the prepare's transferId is the ILP transaction ID (see direct:send-transfer)
                    exchange.setProperty(ENDPOINT, "/transfers/" + transaction.getTransactionId());
                    mojaloopUtil.setTransferHeadersRequest(exchange, transaction);
                    exchange.getIn().setBody(null);
                })
                .process(addTraceHeaderProcessor)
                .setHeader(Exchange.HTTP_METHOD, constant("GET"))
                .setProperty(HOST, simple("{{switch.transfers-host}}"))
                .to("direct:external-api-call");

        from("direct:send-transfer")
                .id("send-transfer")
                .log(LoggingLevel.INFO, "######## PAYER -> SWITCH - transfer request ${exchangeProperty."+TRANSACTION_ID+"} - XFER STEP 1")
                .setProperty(CLASS_TYPE, constant(QuoteSwitchResponseDTO.class))
                .to("direct:body-unmarshling")
                .process(exchange -> {
                    QuoteSwitchResponseDTO quoteResponse = exchange.getIn().getBody(QuoteSwitchResponseDTO.class);
                    Ilp ilp = ilpBuilder.parse(quoteResponse.getIlpPacket(), quoteResponse.getCondition());
                    Transaction transaction = ilp.getTransaction();
                    LocalDateTime expiration = exchange.getProperty(TRANSFER_EXPIRATION_UTC, LocalDateTime.class);
                    if (expiration == null) {
                        expiration = expiryPolicy.transferExpiration(quoteResponse.getExpiration());
                        exchange.setProperty(TRANSFER_EXPIRATION_UTC, expiration);
                    }
                    TransferSwitchRequestDTO request = new TransferSwitchRequestDTO(
                            transaction.getTransactionId(),
                            transaction.getPayer().getPartyIdInfo().getFspId(),
                            transaction.getPayee().getPartyIdInfo().getFspId(),
                            new MoneyData(transaction.getAmount().getAmount(), transaction.getAmount().getCurrency()),
                            ilp.getPacket(),
                            ilp.getCondition(),
                            expiration,
                            objectMapper.readValue(exchange.getProperty(CHANNEL_REQUEST, String.class), TransactionChannelRequestDTO.class).getExtensionList());

                    exchange.getIn().setBody(request);
                    mojaloopUtil.setTransferHeadersRequest(exchange, transaction);
                })
                .process(pojoToString)
                .process(addTraceHeaderProcessor)
                .setHeader(Exchange.HTTP_METHOD, constant("POST"))
                .setProperty(HOST, simple("{{switch.transfers-host}}"))
                .setProperty(ENDPOINT, constant("/transfers"))
                .to("direct:external-api-call");
    }
}
