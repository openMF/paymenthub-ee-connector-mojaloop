package org.mifos.connector.mojaloop.transfer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mifos.connector.common.mojaloop.type.TransferState.ABORTED;
import static org.mifos.connector.common.mojaloop.type.TransferState.COMMITTED;
import static org.mifos.connector.common.mojaloop.type.TransferState.RECEIVED;
import static org.mifos.connector.common.mojaloop.type.TransferState.RESERVED;

import org.junit.jupiter.api.Test;

class TransferOutcomeTest {

    private static final String FULFILMENT = "WLctttbu2HvTsa1XWvUoGRcQozHsqeu9Ahl2JW9Bsu8";

    @Test
    void committedWithFulfilmentIsCommitted() {
        assertThat(TransferOutcome.fromSwitchAnswer(COMMITTED, FULFILMENT)).isEqualTo(TransferOutcome.COMMITTED);
    }

    @Test
    void committedWithoutFulfilmentIsPending() {
        // vNext Beta1 answers GET /transfers/{id} for a RECEIVED transfer like this
        assertThat(TransferOutcome.fromSwitchAnswer(COMMITTED, null)).isEqualTo(TransferOutcome.PENDING);
        assertThat(TransferOutcome.fromSwitchAnswer(COMMITTED, " ")).isEqualTo(TransferOutcome.PENDING);
    }

    @Test
    void abortedIsRejected() {
        assertThat(TransferOutcome.fromSwitchAnswer(ABORTED, null)).isEqualTo(TransferOutcome.REJECTED);
    }

    @Test
    void receivedAndReservedArePending() {
        assertThat(TransferOutcome.fromSwitchAnswer(RECEIVED, null)).isEqualTo(TransferOutcome.PENDING);
        assertThat(TransferOutcome.fromSwitchAnswer(RESERVED, null)).isEqualTo(TransferOutcome.PENDING);
    }

    @Test
    void missingStateIsPending() {
        assertThat(TransferOutcome.fromSwitchAnswer(null, FULFILMENT)).isEqualTo(TransferOutcome.PENDING);
    }

    @Test
    void errorAnsweringThePrepareIsRejected() {
        assertThat(TransferOutcome.fromSwitchError("4001", TransferQueryTracker.OpenQuery.NONE)).isEqualTo(TransferOutcome.REJECTED);
    }

    @Test
    void errorAnsweringAStatusQueryIsPending() {
        assertThat(TransferOutcome.fromSwitchError("3208", TransferQueryTracker.OpenQuery.BEFORE_EXPIRY)).isEqualTo(TransferOutcome.PENDING);
    }
}
