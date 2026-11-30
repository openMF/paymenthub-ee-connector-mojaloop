package org.mifos.connector.mojaloop.quote;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * PHEE-532 review: a quote whose amount the ILP packet can't carry is refused to the payer with an FSPIOP
 * validation error. Building the answer failed instead, and the job retried until the payer's quote timed out.
 */
class QuoteAmountRefusalTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void tooManyDecimalsForTheCurrencyIsA3100() throws Exception {
        String error = QuoteWorkers.amountRefusal("{\"amount\":{\"amount\":\"10.505\",\"currency\":\"USD\"}}", mapper);

        assertThat(mapper.readTree(error).at("/errorInformation/errorCode").asText()).isEqualTo("3100");
        assertThat(mapper.readTree(error).at("/errorInformation/errorDescription").asText())
                .isEqualTo("Generic validation error: Amount 10.505 has more decimals than USD allows (2)");
    }

    @Test
    void anAmountThePacketCanCarryIsNotRefused() {
        assertThat(QuoteWorkers.amountRefusal("{\"amount\":{\"amount\":\"10.5\",\"currency\":\"USD\"}}", mapper)).isNull();
        assertThat(QuoteWorkers.amountRefusal(Map.of("amount", Map.of("amount", "10.5", "currency", "USD")), mapper)).isNull();
    }

    @Test
    void anUnreadableOrMissingRequestIsLeftToTheAnswersOwnPath() {
        assertThat(QuoteWorkers.amountRefusal(null, mapper)).isNull();
        assertThat(QuoteWorkers.amountRefusal("not json", mapper)).isNull();
    }
}
