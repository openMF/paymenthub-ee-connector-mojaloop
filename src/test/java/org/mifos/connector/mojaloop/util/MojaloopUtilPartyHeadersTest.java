package org.mifos.connector.mojaloop.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_DESTINATION;
import static org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_SOURCE;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.PAYEE_FSP_ID;
import static org.mockito.Mockito.mock;

import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import org.mifos.connector.mojaloop.config.SwitchProperties;

/** PHEE-508: the payee's answer to a party lookup went out with the requester as its source. */
class MojaloopUtilPartyHeadersTest {

    private final MojaloopUtil util = new MojaloopUtil(mock(SwitchProperties.class));

    private Exchange requestFrom(String requester) {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.getIn().setHeader(FSPIOP_SOURCE.headerName(), requester);
        return exchange;
    }

    @Test
    void theAnswerComesFromThePayeeAndGoesToTheRequester() {
        Exchange exchange = requestFrom("greenbank");
        exchange.setProperty(PAYEE_FSP_ID, "bluebank");

        util.setPartyHeadersResponse(exchange);

        assertThat(exchange.getIn().getHeader(FSPIOP_SOURCE.headerName())).isEqualTo("bluebank");
        assertThat(exchange.getIn().getHeader(FSPIOP_DESTINATION.headerName())).isEqualTo("greenbank");
    }

    @Test
    void withoutThePayeesFspTheRequesterIsKeptAsBefore() {
        Exchange exchange = requestFrom("greenbank");

        util.setPartyHeadersResponse(exchange);

        assertThat(exchange.getIn().getHeader(FSPIOP_SOURCE.headerName())).isEqualTo("greenbank");
    }

    /** The quote request went to "bluebank" whoever the payee's FSP was. */
    @Test
    void aQuoteRequestGoesToThePayeesFsp() {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty(FSPIOP_SOURCE.headerName(), "bluebank");
        exchange.setProperty(FSPIOP_DESTINATION.headerName(), "greenbank");

        util.setQuoteHeadersRequest(exchange);

        assertThat(exchange.getIn().getHeader(FSPIOP_SOURCE.headerName())).isEqualTo("bluebank");
        assertThat(exchange.getIn().getHeader(FSPIOP_DESTINATION.headerName())).isEqualTo("greenbank");
    }
}
