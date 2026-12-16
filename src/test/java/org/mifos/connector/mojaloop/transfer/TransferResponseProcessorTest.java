package org.mifos.connector.mojaloop.transfer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.connector.mojaloop.camel.config.CamelProperties.CACHED_TRANSACTION_ID;

import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.mojaloop.dto.TransferSwitchResponseDTO;
import org.mifos.connector.common.mojaloop.type.TransferState;

class TransferResponseProcessorTest {

    private static final String ERROR_4001 =
            "{\"errorInformation\":{\"errorCode\":\"4001\",\"errorDescription\":\"Payer FSP insufficient liquidity\"}}";

    private static final String ERROR_3303 =
            "{\"errorInformation\":{\"errorCode\":\"3303\",\"errorDescription\":\"Transfer expired\"}}";

    private static final String ERROR_2001 =
            "{\"errorInformation\":{\"errorCode\":\"2001\",\"errorDescription\":\"Internal server error\"}}";

    private static final String ERROR_3208 =
            "{\"errorInformation\":{\"errorCode\":\"3208\",\"errorDescription\":\"Transfer ID not found\"}}";

    private static Exchange answer(TransferState state, String fulfilment) {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty(CACHED_TRANSACTION_ID, "b6efd5c2-0000-4000-8000-000000000001");
        TransferSwitchResponseDTO body = new TransferSwitchResponseDTO();
        body.setTransferState(state);
        body.setFulfilment(fulfilment);
        exchange.getIn().setBody(body);
        return exchange;
    }

    private static Exchange error(String body) {
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.setProperty(CACHED_TRANSACTION_ID, "b6efd5c2-0000-4000-8000-000000000001");
        exchange.setProperty("transferFailed", true);
        exchange.getIn().setBody(body);
        return exchange;
    }

    @Test
    void committedWithFulfilment() {
        Map<String, Object> vars = TransferResponseProcessor.variablesFor(answer(TransferState.COMMITTED, "ful"), TransferQueryTracker.OpenQuery.NONE);
        assertThat(vars).containsEntry("transferOutcome", "COMMITTED")
                .containsEntry("switchTransferState", "COMMITTED")
                .containsEntry("transferState", "COMMITTED")
                .containsEntry("transferFailed", false);
    }

    @Test
    void committedWithoutFulfilmentKeepsRawStateButIsPending() {
        Map<String, Object> vars = TransferResponseProcessor.variablesFor(answer(TransferState.COMMITTED, null), TransferQueryTracker.OpenQuery.NONE);
        assertThat(vars).containsEntry("transferOutcome", "PENDING")
                .containsEntry("switchTransferState", "COMMITTED");
    }

    @Test
    void aborted() {
        Map<String, Object> vars = TransferResponseProcessor.variablesFor(answer(TransferState.ABORTED, null), TransferQueryTracker.OpenQuery.NONE);
        assertThat(vars).containsEntry("transferOutcome", "REJECTED")
                .containsEntry("switchTransferState", "ABORTED");
    }

    @Test
    void receivedAndReserved() {
        assertThat(TransferResponseProcessor.variablesFor(answer(TransferState.RECEIVED, null), TransferQueryTracker.OpenQuery.NONE))
                .containsEntry("transferOutcome", "PENDING");
        assertThat(TransferResponseProcessor.variablesFor(answer(TransferState.RESERVED, null), TransferQueryTracker.OpenQuery.NONE))
                .containsEntry("transferOutcome", "PENDING");
    }

    @Test
    void errorAnsweringThePrepareIsRejectedWithItsErrorInformation() {
        Map<String, Object> vars = TransferResponseProcessor.variablesFor(error(ERROR_4001), TransferQueryTracker.OpenQuery.NONE);
        assertThat(vars).containsEntry("transferOutcome", "REJECTED")
                .containsEntry("transferFailed", true)
                .containsEntry("errorInformation", ERROR_4001);
    }

    @Test
    void errorAnsweringAStatusQueryIsPending() {
        // vNext Beta1 answered a query with 3208 just before storing the prepare, which it then held RESERVED
        Map<String, Object> vars = TransferResponseProcessor.variablesFor(error(ERROR_3208), TransferQueryTracker.OpenQuery.BEFORE_EXPIRY);
        assertThat(vars).containsEntry("transferOutcome", "PENDING")
                .containsEntry("errorInformation", ERROR_3208);
    }

    @Test
    void notFoundAnsweringAQueryAfterExpiryStaysPending() {
        // vNext Beta1 reserves, and never aborts, a prepare it processes after its expiry, and may answer a query
        // about it 3208 while storing it (seen live), so 3208 isn't conclusive even after expiry
        assertThat(TransferResponseProcessor.variablesFor(error(ERROR_3208), TransferQueryTracker.OpenQuery.AFTER_EXPIRY))
                .containsEntry("transferOutcome", "PENDING");
    }

    @Test
    void otherErrorsAnsweringAQueryAfterExpiryStayPending() {
        assertThat(TransferResponseProcessor.variablesFor(error(ERROR_2001), TransferQueryTracker.OpenQuery.AFTER_EXPIRY))
                .containsEntry("transferOutcome", "PENDING");
    }

    @Test
    void transferExpiredIsRejectedWhateverItAnswers() {
        for (TransferQueryTracker.OpenQuery q : TransferQueryTracker.OpenQuery.values()) {
            assertThat(TransferResponseProcessor.variablesFor(error(ERROR_3303), q)).as("%s", q)
                    .containsEntry("transferOutcome", "REJECTED");
        }
    }

    @Test
    void errorCodeIsReadFromTheErrorBody() {
        assertThat(TransferResponseProcessor.errorCode(ERROR_3208)).isEqualTo("3208");
        assertThat(TransferResponseProcessor.errorCode("not json")).isNull();
        assertThat(TransferResponseProcessor.errorCode(null)).isNull();
    }
}
