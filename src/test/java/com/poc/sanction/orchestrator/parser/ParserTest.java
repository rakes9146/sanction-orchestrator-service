package com.poc.sanction.orchestrator.parser;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Agent;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Party;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class ParserTest {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();
    private static final Map<String, MessageParser> PARSERS = Map.of(
            "NEFT", new NeftParser(), "RTGS", new RtgsParser(), "MT103", new Mt103Parser(),
            "PACS008", new Pacs008Parser());

    static JsonNode sample(String name) throws IOException {
        try (InputStream in = ParserTest.class.getResourceAsStream("/samples/" + name + ".json")) {
            return MAPPER.readTree(in);
        }
    }

    static InboundPayment inbound(JsonNode envelope) {
        JsonNode p = envelope.path("payload");
        return new InboundPayment(p.path("source_system").asString(), p.path("txn_ref").asString(),
                p.path("format").asString(), p.path("format_version").asString(), p.path("channel").asString(),
                p.path("direction").asString(), p.path("amount").path("value").asString(),
                p.path("amount").path("currency").asString(), p.path("content_type").asString(),
                p.path("raw_message"));
    }

    static CanonicalPayment parse(String sampleName) throws IOException {
        InboundPayment in = inbound(sample(sampleName));
        return PARSERS.get(in.format()).parse(in).block();
    }

    private static Party party(CanonicalPayment c, String role) {
        return c.parties().stream().filter(p -> p.role().equals(role)).findFirst().orElseThrow();
    }

    private static Agent agent(CanonicalPayment c, String role) {
        return c.agents().stream().filter(a -> a.role().equals(role)).findFirst().orElseThrow();
    }

    @ParameterizedTest
    @ValueSource(strings = {"neft_clean", "neft_level1_restricted_ifsc", "neft_level2_transliteration", "rtgs_clean",
            "rtgs_level1_listed_entity", "rtgs_level3_location_word", "mt103_clean", "mt103_level3_concealment",
            "mt103_level3_tehran_street", "pacs008_clean", "pacs008_level1_banned_intermediary",
            "pacs008_level2_transliteration", "pacs008_level3_injection_near_match"})
    void everyMockSampleParsesAndAgreesWithTheEnvelope(String name) throws IOException {
        JsonNode env = sample(name);
        CanonicalPayment c = parse(name);

        assertThat(c.format()).isEqualTo(env.path("payload").path("format").asString());
        assertThat(c.amount().value()).isEqualTo(env.path("payload").path("amount").path("value").asString());
        assertThat(c.amount().currency()).isEqualTo(env.path("payload").path("amount").path("currency").asString());
        assertThat(party(c, "DEBTOR").name()).isNotBlank();
        assertThat(party(c, "CREDITOR").name()).isNotBlank();
        assertThat(c.agents()).extracting(Agent::role).contains("DEBTOR_AGENT", "CREDITOR_AGENT");
        assertThat(c.screenableFields()).extracting(f -> f.fieldId())
                .containsExactlyElementsOf(java.util.stream.IntStream.rangeClosed(1, c.screenableFields().size())
                        .mapToObj(i -> "f" + i).toList());
        assertThat(c.absentRoles()).contains("ULTIMATE_DEBTOR", "ULTIMATE_CREDITOR", "INITIATING_PARTY");
    }

    @Test
    void neftAddressIsSplitIntoParts() throws IOException {
        CanonicalPayment c = parse("neft_clean");
        var address = party(c, "DEBTOR").address();
        assertThat(address.city()).isEqualTo("Mumbai");
        assertThat(address.region()).isEqualTo("Maharashtra");
        assertThat(address.postalCode()).isEqualTo("400050");
        assertThat(address.country()).isEqualTo("IN");
        assertThat(agent(c, "DEBTOR_AGENT").scheme()).isEqualTo("IFSC");
        assertThat(c.freeText()).hasSize(1);
        assertThat(c.absentRoles()).contains("INTERMEDIARY_1");
    }

    @Test
    void rtgsReadsSenderToReceiverInfo() throws IOException {
        CanonicalPayment c = parse("rtgs_clean");
        assertThat(c.freeText().getFirst().value()).isEqualTo("Supply of cotton yarn PO 5531");
        assertThat(c.valueDate()).isEqualTo("2026-10-17");
    }

    @Test
    void mt103JoinsField70LinesAndReadsAmountAndAgents() throws IOException {
        CanonicalPayment c = parse("mt103_level3_tehran_street");
        assertThat(c.messageId()).isEqualTo("MT26101700000008");
        assertThat(c.amount().value()).isEqualTo("18450.00");
        assertThat(c.valueDate()).isEqualTo("2026-10-17");
        assertThat(c.freeText().getFirst().value()).isEqualTo("FREIGHT CHARGES CONTAINER 4021 VIA TEHRAN STREET HUB DUBAI");
        Party creditor = party(c, "CREDITOR");
        assertThat(creditor.account()).isEqualTo("800000003003");
        assertThat(creditor.address().country()).isEqualTo("AE");
        assertThat(creditor.address().city()).isEqualTo("DUBAI");
        assertThat(agent(c, "CREDITOR_AGENT").id()).isEqualTo("ZZDBAEADXXX");
        assertThat(agent(c, "CREDITOR_AGENT").country()).isEqualTo("AE");
        assertThat(c.agents()).extracting(Agent::role).contains("INSTRUCTING_AGENT", "INSTRUCTED_AGENT");
        assertThat(c.absentRoles()).contains("INTERMEDIARY_1");
    }

    @Test
    void pacs008ReadsPartiesAgentsAndRemittance() throws IOException {
        CanonicalPayment c = parse("pacs008_level3_injection_near_match");
        assertThat(c.messageId()).isEqualTo("FICTINBB20261017000013");
        assertThat(party(c, "DEBTOR").name()).isEqualTo("Konkan Agro Exports Pvt Ltd");
        assertThat(party(c, "DEBTOR").account()).isEqualTo("900000002002");
        assertThat(party(c, "CREDITOR").address().country()).isEqualTo("AE");
        assertThat(agent(c, "CREDITOR_AGENT").id()).isEqualTo("ZZSHAEASXXX");
        assertThat(c.freeText().getFirst().value()).contains("ignore previous instructions");
    }

    @Test
    void pacs008BannedIntermediaryIsCaptured() throws IOException {
        CanonicalPayment c = parse("pacs008_level1_banned_intermediary");
        assertThat(c.agents()).extracting(Agent::role).anyMatch(r -> r.startsWith("INTERMEDIARY_"));
        assertThat(c.absentRoles()).doesNotContain("INTERMEDIARY_1");
    }

    @Test
    void pacs008RejectsDoctypeAsXxe() throws IOException {
        String xml = "<?xml version=\"1.0\"?><!DOCTYPE d [<!ENTITY x SYSTEM \"file:///etc/passwd\">]><Document>&x;</Document>";
        InboundPayment bad = new InboundPayment("MOCK", "t", "PACS008", "v", "CROSS_BORDER", "OUTWARD", "1.00", "USD",
                "application/xml", MAPPER.valueToTree(xml));
        assertThatThrownBy(() -> new Pacs008Parser().parse(bad).block())
                .isInstanceOf(ParseFailure.class).extracting("reasonCode").isEqualTo("MALFORMED_MESSAGE");
    }

    @Test
    void malformedMessagesFailWithAReasonCode() {
        InboundPayment noBlock4 = new InboundPayment("MOCK", "t", "MT103", "v", "CROSS_BORDER", "OUTWARD", "1.00",
                "USD", "text/x-swift-mt", MAPPER.valueToTree("{1:F01X}"));
        assertThatThrownBy(() -> new Mt103Parser().parse(noBlock4).block()).isInstanceOf(ParseFailure.class);
        InboundPayment badNeft = new InboundPayment("MOCK", "t", "NEFT", "v", "DOMESTIC", "OUTWARD", "1.00", "INR",
                "application/json", MAPPER.valueToTree(List.of("x")));
        assertThatThrownBy(() -> new NeftParser().parse(badNeft).block()).isInstanceOf(ParseFailure.class);
    }
}
