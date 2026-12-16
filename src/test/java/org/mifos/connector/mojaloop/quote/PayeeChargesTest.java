package org.mifos.connector.mojaloop.quote;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.mojaloop.dto.FspMoneyData;
import org.mifos.connector.common.mojaloop.dto.MoneyData;

/** PHEE-563: the payee's quote answer said fee 0.3 and commission 0.4 whatever the AMS charged. */
class PayeeChargesTest {

    @Test
    void theAnswerCarriesTheAmsFeeAndCommission_andTheReceiveAmountIsNetOfThem() {
        QuoteRoutes.PayeeCharges charges = QuoteRoutes.payeeCharges(new MoneyData("100", "USD"),
                new FspMoneyData(new BigDecimal("1.50"), "USD"), new FspMoneyData(new BigDecimal("0.25"), "USD"));

        assertThat(charges.fee().getAmount()).isEqualTo("1.5");
        assertThat(charges.commission().getAmount()).isEqualTo("0.25");
        assertThat(charges.receiveAmount().getAmount()).isEqualTo("98.25");
        assertThat(charges.fee().getCurrency()).isEqualTo("USD");
    }

    @Test
    void noChargesIsZero_notTheOldHardCodedFigures() {
        QuoteRoutes.PayeeCharges charges = QuoteRoutes.payeeCharges(new MoneyData("10.5", "USD"), null, null);

        assertThat(charges.fee().getAmount()).isEqualTo("0");
        assertThat(charges.commission().getAmount()).isEqualTo("0");
        assertThat(charges.receiveAmount().getAmount()).isEqualTo("10.5");
        assertThat(charges.commission().getCurrency()).isEqualTo("USD");
    }
}
