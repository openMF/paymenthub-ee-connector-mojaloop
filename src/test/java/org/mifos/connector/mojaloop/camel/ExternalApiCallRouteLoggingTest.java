package org.mifos.connector.mojaloop.camel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.ENDPOINT;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.HOST;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import org.apache.camel.Exchange;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.model.ToDynamicDefinition;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * PHEE-563: a call to the switch or the oracle logs which kind of call it was and the HTTP status, at INFO and at
 * DEBUG: never the endpoint's identifier, the headers, or a body (parties, amounts, the ILP packet).
 */
class ExternalApiCallRouteLoggingTest {

    private static final String MSISDN = "0495822412";
    private static final String PACKET = "AYICbQAAAAAAAAK8HGcuYmx1ZWJhbmsubXNpc2RuLjA0OTU4MjI0MTKC";
    private static final String REQUEST = """
            {"payee":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"%s"}},"ilpPacket":"%s"}"""
            .formatted(MSISDN, PACKET);
    private static final String ANSWER = """
            {"party":{"partyIdInfo":{"partyIdType":"MSISDN","partyIdentifier":"%s"},"name":"Amelia Williams"}}"""
            .formatted(MSISDN);

    private final Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final DefaultCamelContext camel = new DefaultCamelContext();
    private Level previousLevel;

    @BeforeEach
    void start() throws Exception {
        camel.addRoutes(new ExternalApiCallRoute());
        AdviceWith.adviceWith(camel, "external-api-call", route -> route.weaveByType(ToDynamicDefinition.class).replace()
                .process(exchange -> {
                    exchange.getIn().setHeader(Exchange.HTTP_RESPONSE_CODE, 200);
                    exchange.getIn().setHeader("FSPIOP-Source", "bluebank");
                    exchange.getIn().setBody(ANSWER);
                }));
        camel.start();
        previousLevel = root.getLevel();
        root.setLevel(Level.TRACE); // everything is produced, DEBUG included
        logged.start();
        root.addAppender(logged);
    }

    @AfterEach
    void stop() {
        root.detachAppender(logged);
        root.setLevel(previousLevel);
        camel.stop();
    }

    @Test
    void aPartyLookupLogsItsKindAndStatusOnly() {
        Exchange exchange = new DefaultExchange(camel);
        exchange.setProperty(HOST, "http://switch.example");
        exchange.setProperty(ENDPOINT, "/parties/MSISDN/" + MSISDN);
        exchange.getIn().setHeader("Authorization", "Bearer secret-token");
        exchange.getIn().setHeader("FSPIOP-Destination", "bluebank");
        exchange.getIn().setBody(REQUEST);

        camel.createProducerTemplate().send("direct:external-api-call", exchange);

        assertThat(exchange.getException()).isNull();
        List<String> messages = logged.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
        assertThat(messages).noneSatisfy(line -> assertThat(line).containsAnyOf(MSISDN, PACKET, "Amelia", "secret-token",
                "partyIdentifier", "FSPIOP-"));
        assertThat(messages).anySatisfy(line -> assertThat(line).isEqualTo("External API call: parties answered HTTP 200"));
        // what the callers get is unchanged: the endpoint without its leading "/", and the answer as a string
        assertThat(exchange.getProperty(ENDPOINT)).isEqualTo("parties/MSISDN/" + MSISDN);
        assertThat(exchange.getProperty(ExternalApiCallRoute.RESPONSE_BODY)).isEqualTo(ANSWER);
    }

    @Test
    void theKindIsTheEndpointsFirstSegment() {
        assertThat(ExternalApiCallRoute.callKind("parties/MSISDN/" + MSISDN)).isEqualTo("parties");
        assertThat(ExternalApiCallRoute.callKind("quotes")).isEqualTo("quotes");
        assertThat(ExternalApiCallRoute.callKind("transfers/abc-123/error")).isEqualTo("transfers");
        assertThat(ExternalApiCallRoute.callKind("participants?id=" + MSISDN)).isEqualTo("participants");
        assertThat(ExternalApiCallRoute.callKind("")).isEmpty();
    }
}
