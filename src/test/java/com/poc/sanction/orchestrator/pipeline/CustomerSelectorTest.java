package com.poc.sanction.orchestrator.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class CustomerSelectorTest {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private static final JsonNode PARSED = MAPPER.readTree("""
            {"parties": [{"role": "DEBTOR", "account": "111"}, {"role": "CREDITOR", "account": "222"}],
             "screenable_fields": [{"field_id": "f1", "role": "DEBTOR"}, {"field_id": "f2", "role": "CREDITOR"},
                                   {"field_id": "f3", "role": "CREDITOR_AGENT"}]}
            """);

    private static final Document PAYER = new Document("account_number", "111").append("name", "Payer");
    private static final Document BENEFICIARY = new Document("account_number", "222").append("name", "Beneficiary");

    private static List<JsonNode> hits(String... fieldIds) {
        return java.util.Arrays.stream(fieldIds).map(f -> (JsonNode) MAPPER.createObjectNode().put("field_id", f)).toList();
    }

    @Test
    void theCustomerBehindTheHitComesFirstEvenWhenThePayerIsAlsoOurCustomer() {
        assertThat(CustomerSelector.order(PARSED, hits("f2"), List.of(PAYER, BENEFICIARY))).containsExactly(BENEFICIARY, PAYER);
    }

    @Test
    void aHitOnThePayerPutsThePayerFirst() {
        assertThat(CustomerSelector.order(PARSED, hits("f1"), List.of(BENEFICIARY, PAYER))).containsExactly(PAYER, BENEFICIARY);
    }

    @Test
    void aHitOnABankKeepsEveryCustomerOfThePayment() {
        assertThat(CustomerSelector.hitAccounts(PARSED, hits("f3"))).isEmpty();
        assertThat(CustomerSelector.order(PARSED, hits("f3"), List.of(PAYER, BENEFICIARY))).containsExactly(PAYER, BENEFICIARY);
    }
}
