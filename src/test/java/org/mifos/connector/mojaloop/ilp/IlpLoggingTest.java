package org.mifos.connector.mojaloop.ilp;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ilp.conditions.models.pdp.Money;
import com.ilp.conditions.models.pdp.Transaction;
import java.lang.reflect.Field;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/**
 * PHEE-563: building and reading an ILP packet logs nothing at INFO or above that identifies the payee: not the MSISDN
 * in the ILP address, the transaction JSON, or the packet itself. The byte-level detail is at DEBUG.
 */
class IlpLoggingTest {

    private static final String MSISDN = "0413356887";
    private static final String ADDRESS = "g.greenbank.msisdn." + MSISDN;

    private final Logger logger = (Logger) LoggerFactory.getLogger(IlpConditionHandlerImpl.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private Level previousLevel;

    @BeforeEach
    void capture() {
        previousLevel = logger.getLevel();
        logger.setLevel(Level.TRACE); // everything is produced; only INFO and above is checked
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void release() {
        logger.detachAppender(appender);
        logger.setLevel(previousLevel);
    }

    private static IlpConditionHandlerImpl handler() throws Exception {
        IlpConditionHandlerImpl handler = new IlpConditionHandlerImpl();
        Field mapper = IlpConditionHandlerImpl.class.getDeclaredField("mapper");
        mapper.setAccessible(true);
        mapper.set(handler, new ObjectMapper());
        return handler;
    }

    private List<String> infoAndAbove() {
        return appender.list.stream().filter(e -> e.getLevel().isGreaterOrEqual(Level.INFO)).map(ILoggingEvent::getFormattedMessage)
                .toList();
    }

    @Test
    void buildingAndReadingAPacketLogsNoPayeeDataAtInfo() throws Exception {
        Transaction transaction = new Transaction();
        transaction.setTransactionId("tx-1");
        Money money = new Money();
        money.setAmount("100");
        money.setCurrency("USD");
        transaction.setAmount(money);
        IlpConditionHandlerImpl handler = handler();

        String packet = handler.vNextGetILPPacket(ADDRESS, "100", transaction);
        handler.getTransactionFromIlpPacket(packet);

        assertThat(appender.list).as("the packet steps are still logged, at DEBUG").isNotEmpty();
        assertThat(infoAndAbove()).allSatisfy(message -> {
            assertThat(message).doesNotContain(MSISDN);
            assertThat(message).doesNotContain(packet.substring(0, 20));
            assertThat(message).doesNotContain("tx-1");
        });
    }

    @Test
    void aRefusedAddressIsLoggedWithoutTheAddress() throws Exception {
        String tooLong = "g.greenbank.msisdn." + MSISDN + "9".repeat(120);
        try {
            handler().vNextGetILPPacket(tooLong, "100", new Transaction());
        } catch (Exception expected) {
            // refused: the length check
        }
        assertThat(infoAndAbove()).allSatisfy(message -> assertThat(message).doesNotContain(MSISDN));
    }
}
