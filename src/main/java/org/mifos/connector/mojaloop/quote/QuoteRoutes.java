package org.mifos.connector.mojaloop.quote;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.Processor;
import org.mifos.connector.common.ams.dto.QuoteFspResponseDTO;
import org.mifos.connector.common.camel.ErrorHandlerRouteBuilder;
import org.mifos.connector.common.channel.dto.TransactionChannelRequestDTO;
import org.mifos.connector.common.mojaloop.dto.Extension;
import org.mifos.connector.common.mojaloop.dto.ExtensionList;
import org.mifos.connector.common.mojaloop.dto.FspMoneyData;
import org.mifos.connector.common.mojaloop.dto.MoneyData;
import org.mifos.connector.common.mojaloop.dto.Party;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.dto.QuoteSwitchRequestDTO;
import org.mifos.connector.common.mojaloop.dto.QuoteSwitchResponseDTO;
import org.mifos.connector.common.mojaloop.dto.TransactionType;
import org.mifos.connector.common.mojaloop.type.AmountType;
import org.mifos.connector.mojaloop.camel.trace.AddTraceHeaderProcessor;
import org.mifos.connector.mojaloop.config.BpmnFlowProperties;
import org.mifos.connector.mojaloop.config.MojaloopProperties;
import org.mifos.connector.mojaloop.config.SwitchProperties;
import org.mifos.connector.mojaloop.ilp.Ilp;
import org.mifos.connector.mojaloop.ilp.IlpBuilder;
import org.mifos.connector.mojaloop.model.QuoteCallbackDTO;
import org.mifos.connector.mojaloop.properties.PartyProperties;
import org.mifos.connector.mojaloop.util.MojaloopUtil;
import org.mifos.connector.mojaloop.zeebe.ZeebeProcessStarter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import static java.math.BigDecimal.ZERO;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_DESTINATION;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_SOURCE;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.*;
import static org.mifos.connector.mojaloop.zeebe.ZeebeVariables.*;

@Component
public class QuoteRoutes extends ErrorHandlerRouteBuilder {
    private Logger logger = LoggerFactory.getLogger(this.getClass());

    private final boolean mojaPerfMode;

    private final int mojaPerfRespDelay;

    private final String quoteFlow;

    private final String quoteHost;

    @Autowired
    private org.mifos.connector.mojaloop.transfer.TransferExpiryPolicy expiryPolicy;

    @Autowired
    private IlpBuilder ilpBuilder;

    @Autowired
    private Processor pojoToString;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private ZeebeProcessStarter zeebeProcessStarter;

    @Autowired
    private AddTraceHeaderProcessor addTraceHeaderProcessor;

    @Autowired
    private PartyProperties partyProperties;

    @Autowired
    private MojaloopUtil mojaloopUtil;

    @Autowired
    private QuoteResponseProcessor quoteResponseProcessor;

    public QuoteRoutes(BpmnFlowProperties bpmnFlows, MojaloopProperties mojaloopProperties, SwitchProperties switchProperties) {
        super.configure();
        this.mojaPerfMode = mojaloopProperties.perfMode();
        this.mojaPerfRespDelay = mojaloopProperties.perfRespDelay();
        this.quoteFlow = bpmnFlows.quote();
        this.quoteHost = switchProperties.quotesHost();
    }

    /** What the payee's quote answer charges, from the AMS's local quote (PHEE-563). */
    record PayeeCharges(MoneyData receiveAmount, MoneyData fee, MoneyData commission) {}

    /**
     * The payee's receive amount: the amount less the payee FSP's fee, plus its commission (FSPIOP v1.1 Listing 11). They were hard-coded as 0.3 and 0.4 while
     * the receive amount used the AMS's real figures, so the answer didn't add up.
     * <p>
     * Amount format: {@code ^([0]|([1-9][0-9]{0,17}))([.][0-9]{0,3}[1-9])?$}, so no trailing zeros. A zero fee or
     * commission is null (left out of the answer).
     */
    static PayeeCharges payeeCharges(MoneyData requestAmount, FspMoneyData fspFee, FspMoneyData fspCommission) {
        // at most 4 decimals, the FSPIOP amount pattern: Fineract keeps 6 (PHEE-563 review)
        BigDecimal fee = (fspFee != null && fspFee.getAmount() != null ? fspFee.getAmount() : ZERO).setScale(4, RoundingMode.HALF_EVEN)
                .stripTrailingZeros();
        String feeCurrency = fspFee != null && fspFee.getCurrency() != null ? fspFee.getCurrency() : requestAmount.getCurrency();
        BigDecimal commission = (fspCommission != null && fspCommission.getAmount() != null ? fspCommission.getAmount() : ZERO)
                .setScale(4, RoundingMode.HALF_EVEN).stripTrailingZeros();
        String commissionCurrency = fspCommission != null && fspCommission.getCurrency() != null ? fspCommission.getCurrency()
                : requestAmount.getCurrency();
        // FSPIOP v1.1 Listing 11: Payee Receive Amount = Transfer Amount - Payee FSP Fee + Payee FSP Commission. The
        // commission is paid by the payee FSP to the payer FSP, so it is added back (it was subtracted)
        BigDecimal receive = requestAmount.getAmountDecimal().subtract(fee).add(commission).stripTrailingZeros();
        if (receive.signum() < 0) {
            // a negative amount breaks the FSPIOP pattern and the switch refuses the answer; say why here instead
            throw new IllegalArgumentException("The payee's fee exceeds the quoted amount and commission");
        }
        // A zero fee or commission is left out: both are optional in FSPIOP, and Mojaloop vNext Beta1 refuses an
        // amount of "0" (fspiop-utils-lib FspiopValidator.currencyAndAmount)
        return new PayeeCharges(new MoneyData(receive.toPlainString(), requestAmount.getCurrency()),
                fee.signum() == 0 ? null : new MoneyData(fee.toPlainString(), feeCurrency),
                commission.signum() == 0 ? null : new MoneyData(commission.toPlainString(), commissionCurrency));
    }

    @Override
    public void configure() {
        from("rest:POST:/switch/quotes")
                .log(LoggingLevel.INFO, "######## SWITCH -> PAYEE - forward quote request - STEP 2")
                .setProperty(QUOTE_SWITCH_REQUEST, bodyAs(String.class))
                .choice() // @formatter:off
                    .when(e -> mojaPerfMode)
                        .wireTap("direct:send-delayed-quote-dummy-response")
                    .endChoice()
                .otherwise()
                    //.unmarshal().json(JsonLibrary.Jackson, QuoteSwitchRequestDTO.class)
                    .setProperty(CLASS_TYPE, constant(QuoteSwitchRequestDTO.class))
                    .to("direct:body-unmarshling")
                    .process(exchange -> { // @formatter:on
                                QuoteSwitchRequestDTO request = exchange.getIn().getBody(QuoteSwitchRequestDTO.class);
                                PartyIdInfo payee = request.getPayee().getPartyIdInfo();
                                String tenantId = partyProperties.getPartyByDfsp(payee.getFspId()).getTenantId();

                                zeebeProcessStarter.startZeebeWorkflow(quoteFlow.replace("{tenant}", tenantId),
                                        variables -> {
                                            variables.put("initiator", request.getTransactionType().getInitiator());
                                            variables.put("initiatorType", request.getTransactionType().getInitiatorType());
                                            variables.put("scenario", request.getTransactionType().getScenario());
                                            variables.put("amount", new FspMoneyData(request.getAmount().getAmountDecimal(), request.getAmount().getCurrency()));
                                            variables.put("transactionId", request.getTransactionId());
                                            variables.put("transferCode", request.getTransactionRequestId());    // TODO is that right?

                                            ExtensionList extensionList = request.getExtensionList();
                                            String note = extensionList == null ? "" : extensionList.getExtension().stream()
                                                    .filter(e -> "comment".equals(e.getKey()))
                                                    .findFirst()
                                                    .map(Extension::getValue)
                                                    .orElse("");
                                            variables.put("note", note);

                                            variables.put(QUOTE_ID, request.getQuoteId());
                                            variables.put(FSPIOP_SOURCE.headerName(), payee.getFspId());
                                            variables.put(FSPIOP_DESTINATION.headerName(), request.getPayer().getPartyIdInfo().getFspId());
                                            variables.put(TRANSACTION_ID, request.getTransactionId());
                                            variables.put(QUOTE_SWITCH_REQUEST, exchange.getProperty(QUOTE_SWITCH_REQUEST));
                                            variables.put(QUOTE_SWITCH_REQUEST_AMOUNT, request.getAmount());
                                            variables.put(TENANT_ID, tenantId);
                                            if(exchange.getIn().getHeader("X-Quote-Callback-Url")!=null) {
                                                variables.put("X-Quote-Callback-Url", exchange.getIn().getHeader("X-Quote-Callback-Url"));
                                            }
                                            else {
                                                variables.put("X-Quote-Callback-Url", quoteHost);
                                            }

                                            ZeebeProcessStarter.camelHeadersToZeebeVariables(exchange, variables,
                                                    HEADER_DATE,
                                                    HEADER_TRACEPARENT
                                            );
                                        });
                            }
                    )
                .endChoice()
                .end()
                .setBody(constant(null))
                .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(202));

        from("direct:send-delayed-quote-dummy-response")
                .delay(mojaPerfRespDelay)
                .process(exchange -> {
                    String currency = "TZS";
                    FspMoneyData fspFee = new FspMoneyData(ZERO, currency);
                    FspMoneyData fspCommission = new FspMoneyData(ZERO, currency);

                    QuoteFspResponseDTO response = new QuoteFspResponseDTO();
                    response.setFspFee(fspFee);
                    response.setFspCommission(fspCommission);

                    exchange.getIn().setHeader(LOCAL_QUOTE_RESPONSE, objectMapper.writeValueAsString(response));
                })
                .to("direct:send-quote-to-switch");


        from("rest:PUT:/switch/quotes/{" + QUOTE_ID + "}")
                .setProperty(CLASS_TYPE, constant(QuoteCallbackDTO.class))
                .to("direct:body-unmarshling")
                .process(exchange -> logger.debug("Received callback: {}", objectMapper.writeValueAsString(exchange.getIn().getBody(QuoteCallbackDTO.class))))
                .to("direct:quotes-step4");

        from("direct:quotes-step4")
                .log(LoggingLevel.INFO, "######## SWITCH -> PAYER - response for quote request - STEP 4")
                .process(quoteResponseProcessor)
                .setBody(constant(null))
                .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200));

        from("rest:PUT:/switch/quotes/{" + QUOTE_ID + "}/error")
                .log(LoggingLevel.INFO, "######## SWITCH -> PAYER - quote error")
                .log(LoggingLevel.DEBUG,"Body: ${body}")
                .setProperty(QUOTE_FAILED, constant(true))
                .process(quoteResponseProcessor)
                .setBody(constant(null))
                .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(200));

        from("direct:send-quote-error-to-switch")
                .id("send-quote-error-to-switch")
                //.unmarshal().json(JsonLibrary.Jackson, QuoteSwitchRequestDTO.class)
                .setProperty(CLASS_TYPE, constant(QuoteSwitchRequestDTO.class))
                .to("direct:body-unmarshling")
                .process(e -> {
                    QuoteSwitchRequestDTO request = e.getIn().getBody(QuoteSwitchRequestDTO.class);
                    mojaloopUtil.setQuoteHeadersResponse(e, request);
                    e.getIn().setBody(e.getProperty(ERROR_INFORMATION));
                    e.setProperty(QUOTE_ID, request.getQuoteId());
                })
                .toD("rest:PUT:/quotes/${exchangeProperty." + QUOTE_ID + "}/error?host={{switch.quotes-host}}");

        from("direct:send-quote-to-switch")
                .id("send-quote-to-switch")
                .log(LoggingLevel.INFO, "######## PAYEE -> SWITCH - response for quote request - STEP 3")
                //.unmarshal().json(JsonLibrary.Jackson, QuoteSwitchRequestDTO.class)
                .setProperty(CLASS_TYPE, constant(QuoteSwitchRequestDTO.class))
                .to("direct:body-unmarshling")
                .process(exchange -> {
                    logger.info("######## PAYEE -> SWITCH - response for quote request - STEP 3");
                    QuoteSwitchRequestDTO request = exchange.getIn().getBody(QuoteSwitchRequestDTO.class);
                    MoneyData requestAmount = request.getAmount();
                    stripAmount(requestAmount);

                    Ilp ilp = ilpBuilder.build(request.getTransactionId(),
                            request.getQuoteId(),
                            requestAmount.getAmountDecimal(),
                            requestAmount.getCurrency(),
                            objectMapper.readValue(objectMapper.writeValueAsString(request.getPayer()),
                                    org.mifos.connector.mojaloop.ilp.Party.class),
                            objectMapper.readValue(objectMapper.writeValueAsString(request.getPayee()),
                                    org.mifos.connector.mojaloop.ilp.Party.class),
                            requestAmount.getAmountDecimal());

                    String localQuoteResponseString = exchange.getIn().getHeader(LOCAL_QUOTE_RESPONSE, String.class);
                    QuoteFspResponseDTO localQuoteResponse = objectMapper.readValue(localQuoteResponseString, QuoteFspResponseDTO.class);
                    FspMoneyData fspFee = localQuoteResponse.getFspFee();
                    FspMoneyData fspCommission = localQuoteResponse.getFspCommission();

                    PayeeCharges charges = payeeCharges(requestAmount, fspFee, fspCommission);
                    QuoteSwitchResponseDTO response = new QuoteSwitchResponseDTO(
                            requestAmount,
                            charges.receiveAmount(),
                            charges.fee(),
                            charges.commission(),
                            expiryPolicy.quoteExpiration(),
                            null,
                            ilp.getPacket(),
                            ilp.getCondition(),
                            request.getExtensionList());

                    exchange.getIn().setBody(response);
                    exchange.setProperty(QUOTE_ID, request.getQuoteId());

                    mojaloopUtil.setQuoteHeadersResponse(exchange, request);
                })
                .process(pojoToString)
                // the body carries the ILP packet, which holds both parties' identifiers (PHEE-563)
                .log(LoggingLevel.DEBUG, "Quote response from payee for quote ${exchangeProperty." + QUOTE_ID + "}")
                .setHeader(Exchange.HTTP_METHOD, constant("PUT"))
                .setProperty(ENDPOINT, simple("/quotes/${exchangeProperty." + QUOTE_ID + "}"))
                .to("direct:external-api-call");

        from("direct:send-quote")
                .id("send-quote")
                .log(LoggingLevel.INFO, "######## PAYER -> SWITCH - quote request - STEP 1")
                .process(exchange -> {
                    TransactionChannelRequestDTO channelRequest = objectMapper.readValue(exchange.getProperty(CHANNEL_REQUEST, String.class), TransactionChannelRequestDTO.class);
                    TransactionType transactionType = new TransactionType();
                    transactionType.setInitiator(channelRequest.getTransactionType().getInitiator());
                    transactionType.setInitiatorType(channelRequest.getTransactionType().getInitiatorType());
                    transactionType.setScenario(channelRequest.getTransactionType().getScenario());

                    PartyIdInfo payerParty = channelRequest.getPayer().getPartyIdInfo();
                    String payerFspId = partyProperties.getPartyByTenant(exchange.getProperty(TENANT_ID, String.class)).getFspId();
                    PartyIdInfo requestPayeePartyIdInfo = channelRequest.getPayee().getPartyIdInfo();
                    // the payee's FSP is the one the party lookup found; it was always "bluebank", and the request
                    // always went from "greenbank" (PHEE-508, like PHEE-508 for the lookup)
                    String payeeFspId = exchange.getProperty(PARTY_LOOKUP_FSP_ID, String.class);
                    if (payeeFspId == null || payeeFspId.isBlank()) {
                        throw new IllegalStateException("No payee FSP from the party lookup for transaction "
                                + exchange.getProperty(TRANSACTION_ID, String.class));
                    }
                    Party payer = new Party(
                            new PartyIdInfo(payerParty.getPartyIdType(),
                                    payerParty.getPartyIdentifier(),
                                    null,
                                    payerFspId),
                            null,
                            null,
                            null);


                    Party payee = new Party(
                            new PartyIdInfo(requestPayeePartyIdInfo.getPartyIdType(),
                                    requestPayeePartyIdInfo.getPartyIdentifier(),
                                    null,
                                    payeeFspId),
                            null,
                            null,
                            null);

                    MoneyData requestAmount = channelRequest.getAmount();
                    stripAmount(requestAmount);
                    QuoteSwitchRequestDTO quoteRequest = new QuoteSwitchRequestDTO(
                            exchange.getProperty(TRANSACTION_ID, String.class),
                            null, // TODO previously sent transactionRequest, use this?
                            exchange.getProperty(QUOTE_ID, String.class),
                            payee,
                            payer,
                            AmountType.RECEIVE,
                            requestAmount,
                            null,
                            transactionType,
                            null,
                            null, // TODO should be used other then extensions for comment?
                            null,
                            channelRequest.getExtensionList());
                    exchange.getIn().setBody(quoteRequest);

                    exchange.setProperty(FSPIOP_SOURCE.headerName(), payerFspId);
                    exchange.setProperty(FSPIOP_DESTINATION.headerName(), payeeFspId);
                    mojaloopUtil.setQuoteHeadersRequest(exchange);
                })
                .process(pojoToString)
                .process(addTraceHeaderProcessor)
                .setHeader(Exchange.HTTP_METHOD, constant("POST"))
                .setProperty(HOST, simple("{{switch.quotes-host}}"))
                .setProperty(ENDPOINT, constant("/quotes"))
                .to("direct:external-api-call");
    }

    private void stripAmount(MoneyData requestAmount) {
        requestAmount.setAmount(requestAmount.getAmountDecimal().stripTrailingZeros().toPlainString());
    }
}
