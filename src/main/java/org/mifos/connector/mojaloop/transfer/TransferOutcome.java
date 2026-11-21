package org.mifos.connector.mojaloop.transfer;

import org.mifos.connector.common.mojaloop.type.TransferState;

/**
 * The outcome of a transfer as the payer BPMN sees it, independent of the switch protocol. The BPMN branches only
 * on this value (Zeebe variable {@code transferOutcome}); this connector maps FSPIOP onto it.
 * <p>
 * "No answer" is not an outcome: it is a BPMN timer firing.
 */
public enum TransferOutcome {

    /** The switch committed the transfer: the payer's funds can be booked. */
    COMMITTED,

    /** The switch did not and will not commit the transfer: the payer's hold can be released. */
    REJECTED,

    /** The switch hasn't finished the transfer, or its answer can't be trusted: keep the hold and ask again. */
    PENDING;

    /**
     * Maps an FSPIOP {@code PUT /transfers/{id}} body, the answer to a prepare or to a {@code GET /transfers/{id}}.
     * <p>
     * FSPIOP 1.1 makes {@code fulfilment} mandatory on a successfully completed transfer, so {@code COMMITTED}
     * without one is not trusted. Mojaloop vNext Beta1 (fspiop-api-svc 0.5.1, and upstream main as of 2026-11)
     * answers every {@code GET /transfers/{id}} with {@code transferState: "COMMITTED"} whatever the real state, and
     * with no fulfilment for a transfer that hasn't committed. Booking the payer's funds on that answer would book
     * money the switch never moved.
     */
    public static TransferOutcome fromSwitchAnswer(TransferState transferState, String fulfilment) {
        if (transferState == null) {
            return PENDING;
        }
        return switch (transferState) {
            case COMMITTED -> fulfilment == null || fulfilment.isBlank() ? PENDING : COMMITTED;
            case ABORTED -> REJECTED;
            case RECEIVED, RESERVED -> PENDING;
        };
    }

    /**
     * Maps an FSPIOP {@code PUT /transfers/{id}/error}. The callback route keeps no state, so an error answering the
     * status query can't be told from one answering the prepare; both mean REJECTED (PHEE-476, open question).
     */
    public static TransferOutcome fromSwitchError() {
        return REJECTED;
    }
}
