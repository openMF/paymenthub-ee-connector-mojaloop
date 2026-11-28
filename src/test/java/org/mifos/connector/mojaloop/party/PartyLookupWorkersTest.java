package org.mifos.connector.mojaloop.party;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.CACHED_TRANSACTION_ID;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.PARTY_LOOKUP_WAITER_KEY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import org.mifos.connector.mojaloop.config.MojaloopProperties;
import org.mifos.connector.mojaloop.config.ZeebeProperties;
import org.mifos.connector.mojaloop.zeebe.ZeebeVariables;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-508: the party workers completed their job whatever the route did, because the routes' error handler
 * marks every exception handled.
 */
class PartyLookupWorkersTest {

    @Test
    void aHandledRouteExceptionIsStillAFailure() {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        IllegalStateException thrown = new IllegalStateException("switch answered 500");
        exchange.setProperty(Exchange.EXCEPTION_CAUGHT, thrown);

        assertThat(PartyLookupWorkers.routeFailure(exchange)).isSameAs(thrown);
        assertThat(PartyLookupWorkers.routeFailure(new DefaultExchange(new DefaultCamelContext()))).isNull();
    }

    @Test
    void aMissingJobVariableIsNamed() {
        assertThatThrownBy(() -> PartyLookupWorkers.required(Map.of(), ZeebeVariables.IS_RTP_REQUEST, Boolean.class))
                .hasMessageContaining(ZeebeVariables.IS_RTP_REQUEST);
        assertThat(PartyLookupWorkers.required(Map.of(ZeebeVariables.IS_RTP_REQUEST, false), ZeebeVariables.IS_RTP_REQUEST,
                Boolean.class)).isFalse();
    }

    @Test
    void aFailedLookupFailsEveryWaiterAndLetsTheNextLookupGoOut() throws Exception {
        PartyLookupCorrelationCache cache = new PartyLookupCorrelationCache(new MojaloopProperties(true, false, 100, 60_000L));
        String key = PartyLookupCorrelationCache.key("greenbank", "MSISDN", "123");
        cache.registerWaiter(key, "tx-1");
        cache.registerWaiter(key, "tx-2");
        PartiesResponseProcessor processor = mock(PartiesResponseProcessor.class);
        List<String> failed = new ArrayList<>();
        doAnswer(call -> {
            Exchange published = call.getArgument(0);
            assertThat(published.getProperty(ZeebeVariables.PARTY_LOOKUP_FAILED)).isEqualTo(true);
            failed.add(published.getProperty(CACHED_TRANSACTION_ID, String.class));
            return null;
        }).when(processor).process(any());
        PartyLookupWorkers workers = new PartyLookupWorkers(mock(ZeebeProperties.class, org.mockito.Answers.RETURNS_DEEP_STUBS),
                new MojaloopProperties(true, false, 100, 60_000L));
        DefaultCamelContext camel = new DefaultCamelContext();
        ReflectionTestUtils.setField(workers, "partyLookupCorrelationCache", cache);
        ReflectionTestUtils.setField(workers, "partiesResponseProcessor", processor);
        ReflectionTestUtils.setField(workers, "camelContext", camel);
        Exchange exchange = new DefaultExchange(camel);
        exchange.setProperty(PARTY_LOOKUP_WAITER_KEY, key);

        workers.lookupFailed(exchange, "tx-1", new IllegalStateException("GET /parties failed"));

        assertThat(failed).containsExactly("tx-1", "tx-2");
        // the identifier isn't left "already pending" for the lookup timeout
        assertThat(cache.registerWaiter(key, "tx-3")).isTrue();
    }
}
