package org.mifos.connector.mojaloop.party;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;
import org.mifos.connector.common.mojaloop.dto.Party;
import org.mifos.connector.common.mojaloop.dto.PartyIdInfo;
import org.mifos.connector.common.mojaloop.type.IdentifierType;
import org.mifos.connector.mojaloop.config.BpmnFlowProperties;
import org.mifos.connector.mojaloop.config.MojaloopProperties;
import org.mifos.connector.mojaloop.config.SwitchProperties;

/**
 * PHEE-508: the payee's party answer carries the FSP the payer quotes. The AMS connector's setting
 * (payeefsp by default) isn't a switch participant, so the answer carries the payee's real FSP.
 */
class PartyLookupRoutesFspIdTest {

    private final PartyLookupRoutes routes = new PartyLookupRoutes(mock(BpmnFlowProperties.class),
            new MojaloopProperties(true, false, 100, 60_000L), mock(SwitchProperties.class));

    private static Party answered(String fspId) {
        return new Party(new PartyIdInfo(IdentifierType.MSISDN, "0495822412", "sub", fspId), "mcc", "Amelia", null);
    }

    @Test
    void theAmsConnectorsFspIdIsReplacedByThePayees() {
        Party party = routes.withFspId(answered("payeefsp"), "bluebank");

        assertThat(party.getPartyIdInfo().getFspId()).isEqualTo("bluebank");
        assertThat(party.getPartyIdInfo().getPartyIdentifier()).isEqualTo("0495822412");
        assertThat(party.getPartyIdInfo().getPartySubIdOrType()).isEqualTo("sub");
        assertThat(party.getName()).isEqualTo("Amelia");
    }

    @Test
    void aMatchingOrUnknownFspLeavesTheAnswerAsItIs() {
        Party answer = answered("bluebank");
        assertThat(routes.withFspId(answer, "bluebank")).isSameAs(answer);
        assertThat(routes.withFspId(answer, null)).isSameAs(answer);
    }
}
