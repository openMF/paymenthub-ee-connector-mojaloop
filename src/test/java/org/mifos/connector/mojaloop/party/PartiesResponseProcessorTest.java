package org.mifos.connector.mojaloop.party;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.client.ZeebeClient;
import java.util.Map;
import org.apache.camel.Exchange;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import org.mifos.connector.common.mojaloop.dto.Party;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.dto.PartySwitchResponseDTO;
import org.mifos.connector.common.mojaloop.type.IdentifierType;
import org.mifos.connector.mojaloop.camel.config.CamelProperties;
import org.mifos.connector.mojaloop.zeebe.ZeebeVariables;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

/** PHEE-508: the quote goes to the payee's FSP; fspId is optional in an FSPIOP party answer. */
class PartiesResponseProcessorTest {

    @SuppressWarnings("unchecked")
    private Map<String, Object> published(String fspIdInBody, String callbackSource) {
        ZeebeClient zeebe = mock(ZeebeClient.class, Answers.RETURNS_DEEP_STUBS);
        PartiesResponseProcessor processor = new PartiesResponseProcessor();
        ReflectionTestUtils.setField(processor, "zeebeClient", zeebe);
        Exchange exchange = new DefaultExchange(new DefaultCamelContext());
        exchange.getIn().setBody(new PartySwitchResponseDTO(new Party(new PartyIdInfo(IdentifierType.MSISDN, "0495822412", null, fspIdInBody), null, null, null)));
        exchange.getIn().setHeader(org.mifos.connector.common.mojaloop.type.MojaloopHeaders.FSPIOP_SOURCE.headerName(), callbackSource);
        exchange.setProperty(CamelProperties.CACHED_TRANSACTION_ID, "tx-1");
        ArgumentCaptor<Map<String, Object>> variables = ArgumentCaptor.forClass(Map.class);
        when(zeebe.newPublishMessageCommand().messageName(anyString()).correlationKey(anyString()).timeToLive(any()).variables(variables.capture()))
                .thenReturn(mock(io.camunda.zeebe.client.api.command.PublishMessageCommandStep1.PublishMessageCommandStep3.class, Answers.RETURNS_DEEP_STUBS));

        processor.process(exchange);

        return variables.getValue();
    }

    @Test
    void theAnswersFspIdIsUsed() {
        assertThat(published("bluebank", "bluebank")).containsEntry(ZeebeVariables.PARTY_LOOKUP_FSP_ID, "bluebank");
    }

    @Test
    void withoutOneTheAnswersSenderIs() {
        assertThat(published(null, "bluebank")).containsEntry(ZeebeVariables.PARTY_LOOKUP_FSP_ID, "bluebank");
    }
}
