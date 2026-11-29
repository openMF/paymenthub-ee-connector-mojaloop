package org.mifos.connector.mojaloop.zeebe;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.slf4j.LoggerFactory;

/** PHEE-508: the quote workers fail their job when the route behind it failed, as the party workers do. */
class JobFailuresTest {

    @Test
    void aHandledRouteExceptionIsAFailure() {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        assertThat(JobFailures.routeFailure(exchange)).isNull();
        IllegalStateException thrown = new IllegalStateException("No payee FSP from the party lookup");
        exchange.setProperty(Exchange.EXCEPTION_CAUGHT, thrown);
        assertThat(JobFailures.routeFailure(exchange)).isSameAs(thrown);
    }

    @Test
    void aFailedJobIsRetriedWithABackoff() {
        JobClient client = mock(JobClient.class, Answers.RETURNS_DEEP_STUBS);
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(9L);
        when(job.getRetries()).thenReturn(3);

        JobFailures.fail(client, job, "Could not send the quote", new IllegalStateException("x"), LoggerFactory.getLogger(getClass()));

        verify(client.newFailCommand(9L)).retries(2);
        verify(client.newFailCommand(9L).retries(anyInt())).retryBackoff(JobFailures.RETRY_BACKOFF);
    }

    @Test
    void retriesWhileAttemptsAreLeft() {
        JobClient client = mock(JobClient.class, Answers.RETURNS_DEEP_STUBS);
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(9L);
        when(job.getRetries()).thenReturn(2);

        assertThat(JobFailures.retryUnlessLastAttempt(client, job, "Could not send the quote", new IllegalStateException("x"),
                LoggerFactory.getLogger(getClass()))).isTrue();
        verify(client.newFailCommand(9L)).retries(1);
    }

    @Test
    void theLastAttemptLeavesTheJobToComplete() {
        JobClient client = mock(JobClient.class);
        ActivatedJob job = mock(ActivatedJob.class);
        when(job.getKey()).thenReturn(9L);
        when(job.getRetries()).thenReturn(1);

        assertThat(JobFailures.retryUnlessLastAttempt(client, job, "Could not send the quote", new IllegalStateException("x"),
                LoggerFactory.getLogger(getClass()))).isFalse();
        verify(client, never()).newFailCommand(anyLong());
    }
}
