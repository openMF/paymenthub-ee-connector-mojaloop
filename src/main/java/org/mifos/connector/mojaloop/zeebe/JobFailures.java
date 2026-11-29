package org.mifos.connector.mojaloop.zeebe;

import io.camunda.zeebe.client.api.response.ActivatedJob;
import io.camunda.zeebe.client.api.worker.JobClient;
import java.time.Duration;
import org.apache.camel.Exchange;
import org.slf4j.Logger;

/** What the workers do when the Camel route behind a job failed (PHEE-508). */
public final class JobFailures {

    /** How long Zeebe waits before retrying a failed job: long enough to ride out a switch restart. */
    public static final Duration RETRY_BACKOFF = Duration.ofSeconds(5);

    private JobFailures() {}

    /**
     * The exception a route threw. ErrorHandlerRouteBuilder marks every exception handled, so after
     * {@code producerTemplate.send} it's only in {@link Exchange#EXCEPTION_CAUGHT}: the workers didn't see it and
     * completed their job as if the route had worked.
     */
    public static Exception routeFailure(Exchange exchange) {
        Exception exception = exchange.getException();
        return exception != null ? exception : exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class);
    }

    /**
     * For a job whose flow has its own failure path behind it (a timer that retries, then tells the channel): fails
     * the job with a backoff while Zeebe has retries left, and returns true; the caller returns. On the last attempt
     * it logs and returns false, and the caller completes the job, so the flow's own failure path ends the payment
     * instead of an incident nobody is told about.
     */
    public static boolean retryUnlessLastAttempt(JobClient client, ActivatedJob job, String what, Exception failure, Logger logger) {
        if (job.getRetries() > 1) {
            fail(client, job, what, failure, logger);
            return true;
        }
        logger.error("{} (job {}, last attempt): {}; completing the job so the flow's timeout ends it", what, job.getKey(),
                failure == null ? "" : failure.toString());
        return false;
    }

    /** Fails the job with a backoff: Zeebe retries it, then raises an incident naming {@code what}. */
    public static void fail(JobClient client, ActivatedJob job, String what, Exception failure, Logger logger) {
        logger.error("{} (job {}, {} retries left): {}", what, job.getKey(), job.getRetries() - 1, failure == null ? "" : failure.toString());
        client.newFailCommand(job.getKey()).retries(Math.max(job.getRetries() - 1, 0)).retryBackoff(RETRY_BACKOFF)
                .errorMessage(failure == null ? what : what + ": " + failure).send();
    }
}
