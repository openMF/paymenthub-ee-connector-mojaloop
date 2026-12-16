package org.mifos.connector.mojaloop.zeebe;

public class ZeebeVariables {

    private ZeebeVariables() {}

    public static final String ACCOUNT_CURRENCY = "accountCurrency";
    public static final String AUTH_RETRIES_LEFT_COUNT = "authRetriesLeftCount";
    public static final String AUTH_VALIDATION_SUCCESS = "authValidationSuccess";
    public static final String CHANNEL_REQUEST = "channelRequest";
    public static final String ERROR_INFORMATION = "errorInformation";
    public static final String INITIATOR_FSP_ID = "initiatorFspId";
    public static final String IS_AUTHORISATION_REQUIRED = "isAuthorisationRequired";
    public static final String IS_RTP_REQUEST = "isRtpRequest";
    public static final String LOCAL_QUOTE_RESPONSE = "localQuoteResponse";
    public static final String ORIGIN_DATE = "originDate";
    public static final String PARTY_ID = "partyId";
    public static final String PARTY_ID_TYPE = "partyIdType";
    public static final String PARTY_LOOKUP_FAILED = "partyLookupFailed";
    public static final String PARTY_LOOKUP_FSP_ID = "partyLookupFspId";
    public static final String PARTY_LOOKUP_RETRY_COUNT = "partyLookupRetryCount";
    public static final String PAYEE_PARTY_RESPONSE = "payeePartyResponse";
    public static final String PAYEE_QUOTE_RESPONSE = "payeeQuoteResponse";
    public static final String PAYER_AUTHORISATION_RETRY_COUNT = "payerAuthorisationRetryCount";
    public static final String PAYER_CONFIRMATION_RETRY_COUNT = "payerConfirmationRetryCount";
    public static final String PAYER_CONFIRMED = "payerConfirmed";
    public static final String QUOTE_ID = "quoteId";
    public static final String QUOTE_FAILED = "quoteFailed";
    public static final String QUOTE_SWITCH_REQUEST = "quoteSwitchRequest";
    public static final String QUOTE_SWITCH_REQUEST_AMOUNT = "quoteSwitchRequestAmount";
    public static final String SWITCH_TRANSFER_REQUEST = "switchTransferRequest";
    /** The switch's raw transfer state, for logs and the Ops UI. BPMNs branch on {@link #TRANSFER_OUTCOME}. */
    public static final String SWITCH_TRANSFER_STATE = "switchTransferState";
    public static final String TENANT_ID = "tenantId";
    public static final String TIMEOUT_QUOTE_RETRY_COUNT = "quoteRetryCount";
    public static final String TIMEOUT_TRANSFER_RETRY_COUNT = "transferRetryCount";
    public static final String TRANSACTION_ID = "transactionId";
    public static final String TRANSACTION_REQUEST = "transactionRequest";
    public static final String TRANSACTION_REQUEST_FAILED = "transactionRequestFailed";
    public static final String TRANSACTION_REQUEST_RESPONSE = "transactionRequestResponse";
    public static final String TRANSACTION_REQUEST_RETRY_COUNT = "transactionRequestRetryCount";
    public static final String TRANSACTION_STATE = "transactionState";
    public static final String TRANSFER_FAILED = "transferFailed";
    /** The prepared transfer's expiry (UTC, ISO-8601 with offset), set by send-transfer-request. */
    public static final String TRANSFER_EXPIRATION = "transferExpiration";
    /**
     * Until when the payer waits for the switch's answer: expiry plus grace (UTC, ISO-8601 with offset), set by
     * send-transfer-request.
     */
    public static final String TRANSFER_FINAL_QUERY_AT = "transferFinalQueryAt";
    /** Switch-neutral outcome of a transfer: COMMITTED, REJECTED or PENDING. See TransferOutcome. */
    public static final String TRANSFER_OUTCOME = "transferOutcome";
    /** FSPIOP transfer state. Kept for flows that still read it; new flows use {@link #TRANSFER_OUTCOME}. */
    public static final String TRANSFER_STATE = "transferState";
    public static final String PAYEE_TENANT_ID = "payeeTenantId";
    /** The FSP the switch addressed an inbound party lookup to (its FSPIOP-Destination). */
    public static final String PAYEE_FSP = "payeeFspId";

}
