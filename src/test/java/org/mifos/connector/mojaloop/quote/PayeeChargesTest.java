package org.mifos.connector.mojaloop.quote;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.mojaloop.dto.FspMoneyData;
import org.mifos.connector.common.mojaloop.dto.MoneyData;

/** PHEE-563: the payee's quote answer said fee 0.3 and commission 0.4 whatever the AMS charged. */
class PayeeChargesTest {

    @Test
    void theAnswerCarriesTheAmsFeeAndCommission_andTheReceiveAmountFollowsListing11() {
        QuoteRoutes.PayeeCharges charges = QuoteRoutes.payeeCharges(new MoneyData("100", "USD"),
                new FspMoneyData(new BigDecimal("1.50"), "USD"), new FspMoneyData(new BigDecimal("0.25"), "USD"));

        assertThat(charges.fee().getAmount()).isEqualTo("1.5");
        assertThat(charges.commission().getAmount()).isEqualTo("0.25");
        // FSPIOP v1.1 Listing 11: transfer amount - payee FSP fee + payee FSP commission
        assertThat(charges.receiveAmount().getAmount()).isEqualTo("98.75");
        assertThat(charges.fee().getCurrency()).isEqualTo("USD");
    }

    @Test
    void noChargesAreLeftOut_notTheOldHardCodedFigures_norAZeroVNextRefuses() {
        QuoteRoutes.PayeeCharges none = QuoteRoutes.payeeCharges(new MoneyData("10.5", "USD"), null, null);
        QuoteRoutes.PayeeCharges zero = QuoteRoutes.payeeCharges(new MoneyData("10.5", "USD"),
                new FspMoneyData(new BigDecimal("0.000000"), "USD"), new FspMoneyData(BigDecimal.ZERO, "USD"));

        for (QuoteRoutes.PayeeCharges charges : new QuoteRoutes.PayeeCharges[] { none, zero }) {
            assertThat(charges.fee()).isNull();
            assertThat(charges.commission()).isNull();
            assertThat(charges.receiveAmount().getAmount()).isEqualTo("10.5");
        }
    }

    @Test
    void chargesAreRoundedToFourDecimalsAndCantExceedTheAmount() {
        QuoteRoutes.PayeeCharges charges = QuoteRoutes.payeeCharges(new MoneyData("10", "USD"),
                new FspMoneyData(new BigDecimal("0.123456"), "USD"), null);
        assertThat(charges.fee().getAmount()).isEqualTo("0.1235");
        assertThat(charges.receiveAmount().getAmount()).isEqualTo("9.8765");

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> QuoteRoutes.payeeCharges(new MoneyData("1", "USD"),
                new FspMoneyData(new BigDecimal("2"), "USD"), null)).isInstanceOf(IllegalArgumentException.class);
    }
}
