package org.mifos.connector.mojaloop.party;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.CACHED_TRANSACTION_ID;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.PARTY_LOOKUP_ALREADY_PENDING;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.PARTY_LOOKUP_WAITER_ENTRY;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.PARTY_LOOKUP_WAITER_KEY;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.connector.mojaloop.config.MojaloopProperties;
import org.mifos.connector.mojaloop.config.ZeebeProperties;
import org.mifos.connector.mojaloop.properties.Party;
import org.mifos.connector.mojaloop.properties.PartyProperties;
import org.mifos.connector.mojaloop.zeebe.ZeebeVariables;
import org.mockito.Answers;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * PHEE-508: the party workers completed their job whatever the route did, because the routes' error handler
 * marks every exception handled. Each handler runs here with a mocked Zeebe job and a stand-in for its route.
 */
class PartyLookupWorkersTest {

    private static final String KEY = PartyLookupCorrelationCache.key("greenbank", "MSISDN", "123");

    private final PartyLookupCorrelationCache cache = new PartyLookupCorrelationCache(new MojaloopProperties(true, false, 100, 60_000L));
    private final PartiesResponseProcessor processor = mock(PartiesResponseProcessor.class);
    private final ProducerTemplate producer = mock(ProducerTemplate.class);
    private final JobClient client = mock(JobClient.class, Answers.RETURNS_DEEP_STUBS);
    private final List<String> failedTransactions = new ArrayList<>();
    private final DefaultCamelContext camel = new DefaultCamelContext();
    private PartyLookupWorkers workers;

    @BeforeEach
    void setUp() throws Exception {
        workers = new PartyLookupWorkers(mock(ZeebeProperties.class, Answers.RETURNS_DEEP_STUBS),
                new MojaloopProperties(true, false, 100, 60_000L));
        PartyProperties parties = mock(PartyProperties.class);
        Party greenbank = new Party();
        greenbank.setTenantId("greenbank");
        greenbank.setFspId("greenbank");
        when(parties.getPartyByTenant("greenbank")).thenReturn(greenbank);
        ReflectionTestUtils.setField(workers, "partyLookupCorrelationCache", cache);
        ReflectionTestUtils.setField(workers, "partiesResponseProcessor", processor);
        ReflectionTestUtils.setField(workers, "camelContext", camel);
        ReflectionTestUtils.setField(workers, "producerTemplate", producer);
        ReflectionTestUtils.setField(workers, "partyProperties", parties);
        ReflectionTestUtils.setField(workers, "objectMapper", new com.fasterxml.jackson.databind.ObjectMapper());
        doAnswer(call -> {
            Exchange published = call.getArgument(0);
            assertThat(published.getProperty(ZeebeVariables.PARTY_LOOKUP_FAILED)).isEqualTo(true);
            failedTransactions.add(published.getProperty(CACHED_TRANSACTION_ID, String.class));
            return null;
        }).when(processor).process(any());
    }

    private static ActivatedJob job(int retries, String transactionId) {
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(42L);
        when(job.getRetries()).thenReturn(retries);
        when(job.getVariablesAsMap()).thenAnswer(call -> {
            Map<String, Object> variables = new HashMap<>();
            if (transactionId != null) {
                variables.put(ZeebeVariables.TRANSACTION_ID, transactionId);
            }
            variables.put(ZeebeVariables.IS_RTP_REQUEST, false);
            variables.put(ZeebeVariables.TENANT_ID, "greenbank");
            variables.put(ZeebeVariables.CHANNEL_REQUEST, "{}");
            return variables;
        });
        return job;
    }

    /** Stands in for direct:send-party-lookup: registers the waiter, then the GET fails (or not). */
    private void theRouteRegistersAndThen(boolean getFails) {
        doAnswer(call -> {
            Exchange exchange = call.getArgument(1);
            PartyLookupCorrelationCache.Registration registration = cache.register(KEY, exchange.getProperty(ZeebeVariables.TRANSACTION_ID,
                    String.class));
            exchange.setProperty(PARTY_LOOKUP_WAITER_KEY, KEY);
            exchange.setProperty(PARTY_LOOKUP_WAITER_ENTRY, registration.entry());
            exchange.setProperty(PARTY_LOOKUP_ALREADY_PENDING, !registration.first());
            if (getFails) {
                exchange.setProperty(Exchange.EXCEPTION_CAUGHT, new IllegalStateException("Connection refused"));
            }
            return exchange;
        }).when(producer).send(eq("direct:send-party-lookup"), any(Exchange.class));
    }

    @Test
    void aLookupThatWentOutCompletesTheJob() {
        theRouteRegistersAndThen(false);

        workers.handleLookupRequest(client, job(3, "tx-1"));

        verify(client).newCompleteCommand(42L);
        verify(client, never()).newFailCommand(anyLong());
        assertThat(failedTransactions).isEmpty();
    }

    @Test
    void aTransientFailureFailsTheJobForARetryAndReleasesTheIdentifier() {
        theRouteRegistersAndThen(true);

        workers.handleLookupRequest(client, job(3, "tx-1"));

        verify(client).newFailCommand(42L);
        verify(client, never()).newCompleteCommand(anyLong());
        assertThat(failedTransactions).isEmpty();
        // the retry sends again instead of being told a lookup is already pending
        assertThat(cache.registerWaiter(KEY, "tx-1")).isTrue();
    }

    @Test
    void theLastAttemptFailsEveryTransactionWaitingOnTheLookup() {
        doAnswer(call -> {
            Exchange exchange = call.getArgument(1);
            // tx-1 sends; tx-0 joins its lookup while the GET is in flight; then the GET fails
            PartyLookupCorrelationCache.Registration registration = cache.register(KEY, "tx-1");
            cache.registerWaiter(KEY, "tx-0");
            exchange.setProperty(PARTY_LOOKUP_WAITER_KEY, KEY);
            exchange.setProperty(PARTY_LOOKUP_WAITER_ENTRY, registration.entry());
            exchange.setProperty(PARTY_LOOKUP_ALREADY_PENDING, !registration.first());
            exchange.setProperty(Exchange.EXCEPTION_CAUGHT, new IllegalStateException("Connection refused"));
            return exchange;
        }).when(producer).send(eq("direct:send-party-lookup"), any(Exchange.class));

        workers.handleLookupRequest(client, job(1, "tx-1"));

        assertThat(failedTransactions).containsExactly("tx-1", "tx-0");
        verify(client).newCompleteCommand(42L);
        assertThat(cache.registerWaiter(KEY, "tx-2")).isTrue();
    }

    @Test
    void aMissingTransactionIdFailsTheJob() {
        workers.handleLookupRequest(client, job(3, null));

        verify(client).newFailCommand(42L);
        verify(producer, never()).send(eq("direct:send-party-lookup"), any(Exchange.class));
    }

    @Test
    void aPayeeAnswerThatCannotBeSentFailsTheJob() throws Exception {
        doAnswer(call -> {
            Exchange exchange = call.getArgument(1);
            exchange.setProperty(Exchange.EXCEPTION_CAUGHT, new IllegalStateException("switch answered 500"));
            return exchange;
        }).when(producer).send(eq("direct:send-parties-response"), any(Exchange.class));
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(7L);
        when(job.getRetries()).thenReturn(3);
        when(job.getVariablesAsMap()).thenReturn(new HashMap<>(Map.of(ZeebeVariables.PAYEE_PARTY_RESPONSE, "{}")));

        workers.handleLocalResponse(client, job);

        verify(client).newFailCommand(7L);
        verify(client, never()).newCompleteCommand(anyLong());
    }

    @Test
    void aHandledRouteExceptionIsStillAFailure() {
        Exchange exchange = new DefaultExchange(camel);
        IllegalStateException thrown = new IllegalStateException("switch answered 500");
        exchange.setProperty(Exchange.EXCEPTION_CAUGHT, thrown);

        assertThat(PartyLookupWorkers.routeFailure(exchange)).isSameAs(thrown);
        assertThat(PartyLookupWorkers.routeFailure(new DefaultExchange(camel))).isNull();
    }

    @Test
    void aMissingJobVariableIsNamed() {
        assertThatThrownBy(() -> PartyLookupWorkers.required(Map.of(), ZeebeVariables.IS_RTP_REQUEST, Boolean.class))
                .hasMessageContaining(ZeebeVariables.IS_RTP_REQUEST);
    }

    /** PHEE-508: the payee's answer comes from the FSP the switch addressed. */
    @Test
    void thePayeesAnswerComesFromTheFspTheSwitchAddressed() throws Exception {
        java.util.List<String> fsps = new ArrayList<>();
        doAnswer(call -> {
            fsps.add(((Exchange) call.getArgument(1)).getProperty(org.mifos.connector.mojaloop.camel.config.CamelProperties.PAYEE_FSP_ID,
                    String.class));
            return call.getArgument(1);
        }).when(producer).send(eq("direct:send-parties-response"), any(Exchange.class));
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(8L);
        when(job.getRetries()).thenReturn(3);
        when(job.getVariablesAsMap()).thenReturn(new HashMap<>(Map.of(ZeebeVariables.PAYEE_PARTY_RESPONSE, "{}",
                ZeebeVariables.PAYEE_FSP, "bluebank", ZeebeVariables.PAYEE_TENANT_ID, "bluebank")));

        workers.handleLocalResponse(client, job);

        assertThat(fsps).containsExactly("bluebank");
        verify(client).newCompleteCommand(8L);
    }
}
