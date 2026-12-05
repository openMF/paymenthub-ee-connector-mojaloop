package org.mifos.connector.mojaloop.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.TestPropertySource;

/**
 * PHEE-508: "greenbank, bluebank" (the shipped default) opened workers for " bluebank", with the space, so
 * bluebank's jobs were never picked up.
 */
@SpringBootTest(classes = DfspIdsTest.Holder.class)
@TestPropertySource(properties = "dfspids= greenbank, bluebank ,redbank")
class DfspIdsTest {

    @Configuration
    static class Holder {}

    @Value(DfspIds.VALUE)
    private List<String> dfspids;

    @Test
    void eachEntryIsTrimmed() {
        assertThat(dfspids).containsExactly("greenbank", "bluebank", "redbank");
    }
}
