package org.mifos.connector.mojaloop.ilp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ilp.conditions.models.pdp.Money;
import com.ilp.conditions.models.pdp.Transaction;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import org.junit.jupiter.api.Test;

/**
 * The payee's quote answer carries an ILP packet whose address is g.&lt;payee fsp&gt;.msisdn.&lt;number&gt;. It had to
 * be exactly 28 bytes (bluebank with a 10-digit number), so a quote for any other bank failed (PHEE-502).
 */
class IlpAddressLengthTest {

    private static byte[] packetFor(String address) throws Exception {
        IlpConditionHandlerImpl handler = new IlpConditionHandlerImpl();
        Field mapper = IlpConditionHandlerImpl.class.getDeclaredField("mapper");
        mapper.setAccessible(true);
        mapper.set(handler, new ObjectMapper());
        Transaction transaction = new Transaction();
        Money money = new Money();
        money.setAmount("100");
        money.setCurrency("USD");
        transaction.setAmount(money);
        return Base64.getDecoder().decode(handler.vNextGetILPPacket(address, "100", transaction));
    }

    /** The one-byte length written just before the address in the packet. */
    private static int lengthByteBefore(byte[] packet, String address) {
        byte[] wanted = address.getBytes(StandardCharsets.UTF_8);
        outer:
        for (int i = 1; i + wanted.length <= packet.length; i++) {
            for (int j = 0; j < wanted.length; j++) {
                if (packet[i + j] != wanted[j]) {
                    continue outer;
                }
            }
            return packet[i - 1] & 0xff;
        }
        return -1;
    }

    @Test
    void aGreenbankAddressIsCarriedWithItsOwnLength() throws Exception {
        String greenbank = "g.greenbank.msisdn.0413356887"; // 29 bytes
        assertThat(lengthByteBefore(packetFor(greenbank), greenbank)).isEqualTo(29);
    }

    @Test
    void theBluebankAddressStillWorks() throws Exception {
        String bluebank = "g.bluebank.msisdn.0495822412"; // 28 bytes
        assertThat(lengthByteBefore(packetFor(bluebank), bluebank)).isEqualTo(28);
    }

    @Test
    void anAccountNumberPayeeIsAccepted() throws Exception {
        String account = "g.greenbank.account_id.000000012";
        assertThat(lengthByteBefore(packetFor(account), account)).isEqualTo(account.length());
    }

    @Test
    void addressesOf127BytesAreAccepted_128Refused() throws Exception {
        String prefix = "g.greenbank.msisdn.";
        String at127 = prefix + "1".repeat(127 - prefix.length());
        assertThat(lengthByteBefore(packetFor(at127), at127)).isEqualTo(127);
        assertThatThrownBy(() -> packetFor(at127 + "1")).isInstanceOf(IOException.class).hasMessageContaining("Invalid address length");
    }

    @Test
    void anAddressTooLongForAOneByteLengthIsRefused() {
        String tooLong = "g." + "a".repeat(120) + ".msisdn.1";
        assertThatThrownBy(() -> packetFor(tooLong)).isInstanceOf(IOException.class).hasMessageContaining("Invalid address length");
    }
}
