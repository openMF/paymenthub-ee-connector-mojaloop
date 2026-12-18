package org.mifos.connector.mojaloop.camel;

import static org.mifos.connector.mojaloop.camel.config.CamelProperties.CUSTOM_HEADER_FILTER_STRATEGY;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.ENDPOINT;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.HOST;

import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

/**
 * Calls the switch or the oracle at {@code HOST}/{@code ENDPOINT}.
 *
 * <p>
 * PHEE-563: it logs which kind of call it made ({@code parties}, {@code quotes}, {@code transfers}...) and the HTTP
 * status, nothing more. It used to log every request and response at INFO, headers and body: the endpoint
 * ({@code parties/MSISDN/<number>}), the parties' names and identifiers, the amounts and the ILP packet, which encodes the
 * payee's address.
 * </p>
 */
@Component
public class ExternalApiCallRoute extends RouteBuilder {

    /** The property the response body is kept in, as a string. */
    static final String RESPONSE_BODY = "responseBody";

    private static final String CALL_KIND = "externalApiCallKind";

    @Override
    public void configure() {
        from("direct:external-api-call").id("external-api-call").process(exchange -> {
            // remove the leading "/" from the endpoint
            String endpoint = exchange.getProperty(ENDPOINT, String.class);
            if (endpoint.startsWith("/")) {
                endpoint = endpoint.substring(1);
                exchange.setProperty(ENDPOINT, endpoint);
            }
            exchange.setProperty(CALL_KIND, callKind(endpoint));
        }).log(LoggingLevel.DEBUG, "External API call: ${exchangeProperty." + CALL_KIND + "} at ${exchangeProperty." + HOST + "}")
                .toD("${exchangeProperty." + HOST + "}/${exchangeProperty." + ENDPOINT + "}" + "?bridgeEndpoint=true"
                        + "&throwExceptionOnFailure=true" + "&headerFilterStrategy=#" + CUSTOM_HEADER_FILTER_STRATEGY)
                .log(LoggingLevel.INFO, "External API call: ${exchangeProperty." + CALL_KIND + "} answered HTTP ${header."
                        + Exchange.HTTP_RESPONSE_CODE + "}")
                .process(exchange -> exchange.setProperty(RESPONSE_BODY, exchange.getIn().getBody(String.class)));
    }

    /**
     * The endpoint's first path segment, which names the kind of call ({@code parties/MSISDN/0413356886} is
     * {@code parties}). The rest can identify a party, so it isn't logged.
     */
    static String callKind(String endpoint) {
        int end = endpoint.length();
        for (char separator : new char[] {'/', '?'}) {
            int at = endpoint.indexOf(separator);
            if (at >= 0 && at < end) {
                end = at;
            }
        }
        return endpoint.substring(0, end);
    }
}
