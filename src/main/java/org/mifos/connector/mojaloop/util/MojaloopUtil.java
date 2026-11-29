package org.mifos.connector.mojaloop.util;

import com.ilp.conditions.models.pdp.Transaction;
import org.apache.camel.Exchange;
import org.mifos.connector.common.mojaloop.dto.QuoteSwitchRequestDTO;
import org.mifos.connector.mojaloop.config.SwitchProperties;
import org.springframework.stereotype.Component;
import java.util.HashMap;
import java.util.Map;
import static org.mifos.connector.common.mojaloop.type.InteroperabilityType.PARTIES_ACCEPT_TYPE;
import static org.mifos.connector.common.mojaloop.type.InteroperabilityType.PARTIES_CONTENT_TYPE;
import static org.mifos.connector.common.mojaloop.type.InteroperabilityType.QUOTES_ACCEPT_TYPE;
import static org.mifos.connector.common.mojaloop.type.InteroperabilityType.QUOTES_CONTENT_TYPE;
import static org.mifos.connector.common.mojaloop.type.InteroperabilityType.TRANSACTIONS_ACCEPT_TYPE;
import static org.mifos.connector.common.mojaloop.type.InteroperabilityType.TRANSACTIONS_CONTENT_TYPE;
import static org.mifos.connector.common.mojaloop.type.InteroperabilityType.TRANSFERS_ACCEPT_TYPE;
import static org.mifos.connector.common.mojaloop.type.InteroperabilityType.TRANSFERS_CONTENT_TYPE;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_DESTINATION;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_SOURCE;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.*;

@Component
public class MojaloopUtil {

    private final String accountLookupService;

    private final String switchQuoteService;

    private final String transferService;

    private final String transactionRequestService;

    public MojaloopUtil(SwitchProperties switchProperties) {
        this.accountLookupService = switchProperties.accountLookupService();
        this.switchQuoteService = switchProperties.quoteService();
        this.transferService = switchProperties.transferService();
        this.transactionRequestService = switchProperties.transactionRequestService();
    }

    /**
     * Headers for the payee's answer to a party lookup: from the payee's FSP ({@code PAYEE_FSP_ID}, when the caller
     * knows it) to the FSP that asked (the request's FSPIOP-Source). Both were the requester's, so bluebank answered as
     * greenbank (PHEE-508).
     */
    public void setPartyHeadersResponse(Exchange exchange) {
        Map<String, Object> headers = new HashMap<>();
        Object requester = exchange.getIn().getHeader(FSPIOP_SOURCE.headerName());
        String payeeFspId = exchange.getProperty(PAYEE_FSP_ID, String.class);
        headers.put(FSPIOP_SOURCE.headerName(), payeeFspId != null ? payeeFspId : requester);
        headers.put(FSPIOP_DESTINATION.headerName(), requester);
        headers.put(HEADER_CONTENT_TYPE, PARTIES_CONTENT_TYPE.headerValue());
        headers.put(HEADER_ACCEPT, PARTIES_ACCEPT_TYPE.headerValue());
        headers.put(HEADER_HOST, accountLookupService);
        setResponseTraceHeaders(exchange, headers);
        finalizeHeaders(exchange, headers);
    }

    public void setPartyHeadersRequest(Exchange exchange) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(FSPIOP_SOURCE.headerName(), exchange.getIn().getHeader(FSPIOP_SOURCE.headerName()));
        headers.put(HEADER_CONTENT_TYPE, PARTIES_CONTENT_TYPE.headerValue());
        headers.put(HEADER_ACCEPT, PARTIES_ACCEPT_TYPE.headerValue());
        headers.put(HEADER_HOST, accountLookupService);
        headers.put("Accept", "application/vnd.interoperability.parties+json;version=1.1");
        headers.put("Content-Type", "application/vnd.interoperability.parties+json;version=1.1");
        headers.put("fspiop-date", java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        finalizeHeaders(exchange, headers);
    }

    public void setQuoteHeadersResponse(Exchange e, QuoteSwitchRequestDTO request) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(FSPIOP_SOURCE.headerName(), request.getPayee().getPartyIdInfo().getFspId());
        headers.put(FSPIOP_DESTINATION.headerName(), request.getPayer().getPartyIdInfo().getFspId());
        headers.put(HEADER_CONTENT_TYPE, QUOTES_CONTENT_TYPE.headerValue());
        headers.put(HEADER_HOST, switchQuoteService);
        headers.put("Accept", "application/vnd.interoperability.quotes+json;version=1.1");
        headers.put("Content-Type", "application/vnd.interoperability.quotes+json;version=1.1");
        headers.put("fspiop-date", java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        setResponseTraceHeaders(e, headers);
        finalizeHeaders(e, headers);
    }

    public void setQuoteHeadersRequest(Exchange e) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(FSPIOP_SOURCE.headerName(), e.getProperty(FSPIOP_SOURCE.headerName()));
        // the payee's FSP, set by the caller; it was always "bluebank" (PHEE-508)
        headers.put(FSPIOP_DESTINATION.headerName(), e.getProperty(FSPIOP_DESTINATION.headerName()));
        headers.put(HEADER_CONTENT_TYPE, QUOTES_CONTENT_TYPE.headerValue());
        headers.put(HEADER_ACCEPT, QUOTES_ACCEPT_TYPE.headerValue());
        headers.put(HEADER_HOST, switchQuoteService);
        finalizeHeaders(e, headers);
    }

    public void setTransferHeadersResponse(Exchange e, Transaction transaction) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(FSPIOP_SOURCE.headerName(), transaction.getPayee().getPartyIdInfo().getFspId());
        headers.put(FSPIOP_DESTINATION.headerName(), transaction.getPayer().getPartyIdInfo().getFspId());
        headers.put("Accept", "application/vnd.interoperability.transfers+json;version=1.1");
        headers.put("Content-Type", "application/vnd.interoperability.transfers+json;version=1.1");
        headers.put("fspiop-date", java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        headers.put(HEADER_HOST, transferService);
        setResponseTraceHeaders(e, headers);
        finalizeHeaders(e, headers);
    }

    public void setTransferHeadersRequest(Exchange e, Transaction transaction) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(FSPIOP_SOURCE.headerName(), transaction.getPayer().getPartyIdInfo().getFspId());
        headers.put(FSPIOP_DESTINATION.headerName(), transaction.getPayee().getPartyIdInfo().getFspId());
        headers.put("Accept", "application/vnd.interoperability.transfers+json;version=1.1");
        headers.put("Content-Type", "application/vnd.interoperability.transfers+json;version=1.1");
        headers.put("fspiop-date", java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        headers.put(HEADER_HOST, transferService);
        finalizeHeaders(e, headers);
    }

    public void setTransactionRequestHeadersResponse(Exchange e) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(FSPIOP_SOURCE.headerName(), e.getProperty(FSPIOP_SOURCE.headerName()));
        headers.put(FSPIOP_DESTINATION.headerName(), e.getProperty(FSPIOP_DESTINATION.headerName()));
        headers.put(HEADER_CONTENT_TYPE, TRANSACTIONS_CONTENT_TYPE.headerValue());
        headers.put(HEADER_ACCEPT, TRANSACTIONS_ACCEPT_TYPE.headerValue());
        headers.put(HEADER_HOST, transactionRequestService);
        setResponseTraceHeaders(e, headers);
        finalizeHeaders(e, headers);
    }

    public void setTransactionRequestHeadersRequest(Exchange e) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(FSPIOP_SOURCE.headerName(), e.getProperty(FSPIOP_SOURCE.headerName()));
        headers.put(FSPIOP_DESTINATION.headerName(), e.getProperty(FSPIOP_DESTINATION.headerName()));
        headers.put(HEADER_CONTENT_TYPE, TRANSACTIONS_CONTENT_TYPE.headerValue());
        headers.put(HEADER_ACCEPT, TRANSACTIONS_ACCEPT_TYPE.headerValue());
        headers.put(HEADER_HOST, transactionRequestService);
        finalizeHeaders(e, headers);
    }

    private void finalizeHeaders(Exchange e, Map<String, Object> headers) {
        e.getIn().removeHeaders("*");
        e.getIn().setHeaders(headers);
    }

    private void setResponseTraceHeaders(Exchange exchange, Map<String, Object> headers) {
        headers.put(HEADER_DATE, exchange.getIn().getHeader(HEADER_DATE));
        headers.put(HEADER_TRACEPARENT, exchange.getIn().getHeader(HEADER_TRACEPARENT));
        Object tracestate = exchange.getIn().getHeader(HEADER_TRACESTATE);
        if (tracestate != null) {
            headers.put(HEADER_TRACESTATE, tracestate);
        }
    }
}
