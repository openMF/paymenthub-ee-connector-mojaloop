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

    /** FSPIOP 3208 "Transfer ID not found". */
    public static final String TRANSFER_ID_NOT_FOUND = "3208";

    /** FSPIOP 3303 "Transfer expired". */
    public static final String TRANSFER_EXPIRED = "3303";

    /**
     * Maps an FSPIOP {@code PUT /transfers/{id}/error}.
     * <ul>
     * <li>3303 "Transfer expired": REJECTED, whatever it answers. An expired transfer can no longer be committed, and
     * FSPIOP has the switch roll it back.</li>
     * <li>answering the prepare: REJECTED. The switch refused the transfer, and FSPIOP has the payer cancel its
     * reservation on an error callback.</li>
     * <li>3208 "Transfer ID not found" answering a query sent after the transfer's expiry: REJECTED. The switch can no
     * longer commit it, so a transfer it doesn't have will never commit.</li>
     * <li>any other error answering a status query: PENDING. The query failed, which says nothing final about the
     * transfer. Before expiry even 3208 only says the switch didn't find it when it looked; on Mojaloop vNext Beta1 a
     * query was answered 3208 while the prepare was still being stored.</li>
     * </ul>
     *
     * @param errorCode the FSPIOP error code, or null if the error body couldn't be read
     */
    public static TransferOutcome fromSwitchError(String errorCode, TransferQueryTracker.OpenQuery openQuery) {
        if (TRANSFER_EXPIRED.equals(errorCode)) {
            return REJECTED;
        }
        return switch (openQuery) {
            case NONE -> REJECTED;
            case AFTER_EXPIRY -> TRANSFER_ID_NOT_FOUND.equals(errorCode) ? REJECTED : PENDING;
            case BEFORE_EXPIRY -> PENDING;
        };
    }
}
