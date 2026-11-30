package org.mifos.connector.mojaloop.ilp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ilp.conditions.models.pdp.Money;
import com.ilp.conditions.models.pdp.Transaction;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Base64;
import org.junit.jupiter.api.Test;

/**
 * PHEE-532: the ILP packet's amount was parsed as a whole number, so a Mojaloop payment of 10.50 failed the
 * payee's quote. It is the amount in the currency's minor units, exact.
 */
class IlpAmountTest {

    @Test
    void anAmountWithCentsIsCarriedInMinorUnits() throws IOException {
        assertEquals(1050L, IlpConditionHandlerImpl.ilpAmount("10.50", "USD"));
        assertEquals(1050L, IlpConditionHandlerImpl.ilpAmount("10.5", "USD"));
        assertEquals(20L, IlpConditionHandlerImpl.ilpAmount("0.20", "USD"));
        assertEquals(1000L, IlpConditionHandlerImpl.ilpAmount("10", "USD"));
    }

    @Test
    void eachCurrencyUsesItsOwnMinorUnits() throws IOException {
        assertEquals(500L, IlpConditionHandlerImpl.ilpAmount("500", "JPY"));
        assertEquals(1234L, IlpConditionHandlerImpl.ilpAmount("1.234", "KWD"));
    }

    @Test
    void moreDecimalsThanTheCurrencyHasAreRefusedNotRounded() {
        IOException e = assertThrows(IOException.class, () -> IlpConditionHandlerImpl.ilpAmount("10.505", "USD"));
        assertTrue(e.getMessage().contains("more decimals than USD allows (2)"));
    }

    @Test
    void negativeUnreadableOrCurrencylessAmountsAreRefused() {
        assertThrows(IOException.class, () -> IlpConditionHandlerImpl.ilpAmount("-1", "USD"));
        assertThrows(IOException.class, () -> IlpConditionHandlerImpl.ilpAmount("ten", "USD"));
        assertThrows(IOException.class, () -> IlpConditionHandlerImpl.ilpAmount("10", null));
        assertThrows(IOException.class, () -> IlpConditionHandlerImpl.ilpAmount("10", "USDT"));
    }

    /** The packet's 8-byte amount, right after the type byte and the one-byte contents length of a small packet. */
    @Test
    void thePacketCarriesTheMinorUnits() throws Exception {
        IlpConditionHandlerImpl handler = new IlpConditionHandlerImpl();
        Field mapper = IlpConditionHandlerImpl.class.getDeclaredField("mapper");
        mapper.setAccessible(true);
        mapper.set(handler, new ObjectMapper());
        Transaction transaction = new Transaction();
        Money money = new Money();
        money.setAmount("10.5");
        money.setCurrency("USD");
        transaction.setAmount(money);

        byte[] packet = Base64.getDecoder().decode(handler.vNextGetILPPacket("g.greenbank.msisdn.0413356887", "10.50", transaction));

        int amountAt = (packet[1] & 0x80) == 0 ? 2 : 2 + (packet[1] & 0x7f);
        assertEquals(1050L, ByteBuffer.wrap(packet, amountAt, 8).getLong());
    }
}
