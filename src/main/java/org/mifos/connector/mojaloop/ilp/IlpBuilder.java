/*
 * This Source Code Form is subject to the terms of the Mozilla
 * Public License, v. 2.0. If a copy of the MPL was not distributed
 * with this file, You can obtain one at
 *
 *  https://mozilla.org/MPL/2.0/.
 */
package org.mifos.connector.mojaloop.ilp;

import com.ilp.conditions.models.pdp.Money;
import com.ilp.conditions.models.pdp.PartyIdInfo;
import com.ilp.conditions.models.pdp.Transaction;
import com.ilp.conditions.models.pdp.TransactionType;
import org.mifos.connector.mojaloop.config.ConnectorProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;


import java.io.IOException;
import java.math.BigDecimal;

@Component
public class IlpBuilder {

    private Logger logger = LoggerFactory.getLogger(this.getClass());
    private static final String ILP_ADDRESS_TEMPLATE = "g.%s.%s.%s";

    @Autowired
    private IlpConditionHandlerImpl ilpConditionHandlerImpl;

    private final String conectorIlpSecret;

    public IlpBuilder(ConnectorProperties connectorProperties) {
        this.conectorIlpSecret = connectorProperties.ilpSecret();
    }

    public Ilp build(String transactionId, String quoteId, BigDecimal transactionAmount, String currency, Party payer,
                     Party payee, BigDecimal transferAmount) throws IOException {
        Transaction transaction = mapToTransaction(transactionId, quoteId, transactionAmount, currency, payer, payee);
        return build(transaction, transferAmount);
    }

    public Ilp build(Transaction transaction, BigDecimal amount) throws IOException {
        String ilpAddress = buildIlpAddress(transaction);
        String ilpPacket = ilpConditionHandlerImpl.vNextGetILPPacket(ilpAddress, amount == null ? null : amount.toPlainString(), transaction); 
        String ilpCondition = ilpConditionHandlerImpl.generateCondition(ilpPacket, conectorIlpSecret.getBytes());
        String fulfillment = ilpConditionHandlerImpl.generateFulfillment(ilpPacket, conectorIlpSecret.getBytes());
        Ilp Ilp = new Ilp(ilpPacket, ilpCondition, fulfillment, transaction);
        return Ilp;
    }

    public Ilp parse(String packet, String condition)  {
        return new Ilp(packet, condition, ilpConditionHandlerImpl.getTransactionFromIlpPacket(packet));
    }

    /**
     * The fulfilment for a transfer this connector is the payee of. The condition was issued by this connector in its
     * quote response (see {@link #build(Transaction, BigDecimal)}), so the fulfilment is regenerated from the packet and
     * the ILP secret, and checked against the condition the transfer carries.
     * <p>
     * FSPIOP requires the fulfilment on a committed transfer: the payer uses it as proof the payee committed.
     *
     * @throws IllegalStateException if the fulfilment doesn't match the condition, i.e. this connector didn't issue it
     */
    public String fulfilmentFor(String packet, String condition) {
        String fulfilment = ilpConditionHandlerImpl.generateFulfillment(packet, conectorIlpSecret.getBytes());
        if (condition == null || !ilpConditionHandlerImpl.validateFulfillmentAgainstCondition(fulfilment, condition)) {
            throw new IllegalStateException("Cannot fulfil: the transfer's condition was not issued by this connector");
        }
        return fulfilment;
    }

    public boolean isValidPacketAgainstCondition(String packet, String condition) {
        return ilpConditionHandlerImpl.generateCondition(packet, conectorIlpSecret.getBytes()).equals(condition);
    }

    public String buildIlpAddress(Transaction transaction) {
        PartyIdInfo partyIdInfo = transaction.getPayee().getPartyIdInfo();
        return String.format(ILP_ADDRESS_TEMPLATE, partyIdInfo.getFspId(), partyIdInfo.getPartyIdType(), partyIdInfo.getPartyIdentifier()).toLowerCase();
    }

    private Transaction mapToTransaction(String transactionId, String quoteId, BigDecimal transactionAmount, String currency,
                                         Party payer, Party payee) {
        Money money = new Money();
        // the exact amount: the payer sends it as the transfer amount (a DecimalFormat in the JVM's locale could write "10,5")
        money.setAmount(transactionAmount == null ? null : transactionAmount.stripTrailingZeros().toPlainString());
        money.setCurrency(currency);

        return mapToTransaction(transactionId, quoteId, money, payer, payee);
    }

    private Transaction mapToTransaction(String transactionId, String quoteId, Money transactionAmount, Party payer, Party payee) {
        Transaction transaction = new Transaction();

        transaction.setTransactionId(transactionId);
        transaction.setQuoteId(quoteId);
        transaction.setAmount(transactionAmount);
        transaction.setPayer(payer.getIlpParty());
        transaction.setPayee(payee.getIlpParty());

        TransactionType transactionType = new TransactionType();
        transactionType.setScenario("DEPOSIT");        // or get from request
        transactionType.setInitiator("PAYER");
        transactionType.setInitiatorType("BUSINESS");  // or get from request
        transaction.setTransactionType(transactionType);
        return transaction;
    }
}
