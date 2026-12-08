package org.mifos.connector.mojaloop.ilp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ilp.conditions.models.pdp.Money;
import com.ilp.conditions.models.pdp.Transaction;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Locale;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.type.IdentifierType;
import org.mifos.connector.mojaloop.config.ConnectorProperties;

/**
 * PHEE-532: the ILP packet's amount was parsed as a whole number, so a Mojaloop payment of 10.50 failed the
 * payee's quote. It is the amount in the currency's minor units, exact.
 */
class IlpAmountTest {

    @Test
    void anAmountWithCentsIsCarriedInMinorUnits() throws IOException {
        assertThat(IlpConditionHandlerImpl.ilpAmount("10.50", "USD")).isEqualTo(1050L);
        assertThat(IlpConditionHandlerImpl.ilpAmount("10.5", "USD")).isEqualTo(1050L);
        assertThat(IlpConditionHandlerImpl.ilpAmount("0.20", "USD")).isEqualTo(20L);
        assertThat(IlpConditionHandlerImpl.ilpAmount("10", "USD")).isEqualTo(1000L);
        assertThat(IlpConditionHandlerImpl.ilpAmount("1E+1", "USD")).isEqualTo(1000L);
    }

    @Test
    void eachCurrencyUsesItsOwnMinorUnits() throws IOException {
        assertThat(IlpConditionHandlerImpl.ilpAmount("500", "JPY")).isEqualTo(500L);
        assertThat(IlpConditionHandlerImpl.ilpAmount("1.234", "KWD")).isEqualTo(1234L);
        // no minor units at all (getDefaultFractionDigits is -1): whole units only
        assertThat(IlpConditionHandlerImpl.ilpAmount("1", "XAU")).isEqualTo(1L);
        assertThatThrownBy(() -> IlpConditionHandlerImpl.ilpAmount("1.5", "XAU")).hasMessageContaining("more decimals than XAU allows (0)");
    }

    @Test
    void moreDecimalsThanTheCurrencyHasAreRefusedNotRounded() {
        assertThatThrownBy(() -> IlpConditionHandlerImpl.ilpAmount("10.505", "USD")).isInstanceOf(IOException.class)
                .hasMessageContaining("more decimals than USD allows (2)");
        assertThat(IlpConditionHandlerImpl.ilpAmountRefusal("10.505", "USD")).contains("more decimals than USD allows (2)");
        assertThat(IlpConditionHandlerImpl.ilpAmountRefusal("10.50", "USD")).isNull();
    }

    @Test
    void anAmountTooLargeForTheIntegerIsSaidSo() {
        assertThatThrownBy(() -> IlpConditionHandlerImpl.ilpAmount("100000000000000000", "USD")).hasMessageContaining("too large");
    }

    @Test
    void negativeUnreadableOrCurrencylessAmountsAreRefused() {
        assertThatThrownBy(() -> IlpConditionHandlerImpl.ilpAmount("-1", "USD")).hasMessageContaining("non-negative");
        assertThatThrownBy(() -> IlpConditionHandlerImpl.ilpAmount("ten", "USD")).hasMessageContaining("Invalid amount format");
        assertThatThrownBy(() -> IlpConditionHandlerImpl.ilpAmount("10", null)).hasMessageContaining("Missing currency");
        assertThatThrownBy(() -> IlpConditionHandlerImpl.ilpAmount("10", "USDT")).hasMessageContaining("Not an ISO 4217 currency");
    }

    /** The packet's 8-byte amount, right after the type byte and the contents length. */
    @Test
    void thePacketCarriesTheMinorUnits() throws Exception {
        IlpConditionHandlerImpl handler = handler();
        Transaction transaction = new Transaction();
        Money money = new Money();
        money.setAmount("10.5");
        money.setCurrency("USD");
        transaction.setAmount(money);

        byte[] packet = Base64.getDecoder().decode(handler.vNextGetILPPacket("g.greenbank.msisdn.0413356887", "10.50", transaction));

        int amountAt = (packet[1] & 0x80) == 0 ? 2 : 2 + (packet[1] & 0x7f);
        assertThat(ByteBuffer.wrap(packet, amountAt, 8).getLong()).isEqualTo(1050L);
    }

    /**
     * The packet's transaction amount is what the payer sends as the transfer amount. It went through a DecimalFormat in
     * the JVM's default locale, which wrote "10,5" where the decimal separator is a comma.
     */
    @Test
    void theTransactionAmountDoesntDependOnTheLocale() throws Exception {
        Locale before = Locale.getDefault();
        Locale.setDefault(Locale.GERMANY);
        try {
            IlpBuilder builder = new IlpBuilder(new ConnectorProperties("secret"));
            Method map = IlpBuilder.class.getDeclaredMethod("mapToTransaction", String.class, String.class, BigDecimal.class, String.class,
                    Party.class, Party.class);
            map.setAccessible(true);
            Party payer = new Party(new PartyIdInfo(IdentifierType.MSISDN, "0413356886"));
            Party payee = new Party(new PartyIdInfo(IdentifierType.MSISDN, "0495822412"));

            Transaction transaction = (Transaction) map.invoke(builder, "t1", "q1", new BigDecimal("10.500"), "USD", payer, payee);

            assertThat(transaction.getAmount().getAmount()).isEqualTo("10.5");
        } finally {
            Locale.setDefault(before);
        }
    }

    private static IlpConditionHandlerImpl handler() throws Exception {
        IlpConditionHandlerImpl handler = new IlpConditionHandlerImpl();
        Field mapper = IlpConditionHandlerImpl.class.getDeclaredField("mapper");
        mapper.setAccessible(true);
        mapper.set(handler, new ObjectMapper());
        return handler;
    }
}
