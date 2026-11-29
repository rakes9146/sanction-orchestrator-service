package com.poc.sanction.orchestrator.pipeline;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.bson.Document;
import tools.jackson.databind.JsonNode;

/**
 * Both sides of a payment can be our customers. The record that matters is the one of the party that raised a hit, so those come
 * first (in hit order); any other customer on the payment follows. A pure function: no I/O.
 */
final class CustomerSelector {

    private CustomerSelector() {
    }

    /** Account numbers of the parties whose fields raised a hit, in hit order. */
    static List<String> hitAccounts(JsonNode parsed, List<JsonNode> hits) {
        Set<String> accounts = new LinkedHashSet<>();
        for (JsonNode hit : hits) {
            String fieldId = hit.path("field_id").asString("");
            for (JsonNode field : parsed.path("screenable_fields")) {
                if (!field.path("field_id").asString("").equals(fieldId)) {
                    continue;
                }
                String role = field.path("role").asString("");
                for (JsonNode party : parsed.path("parties")) {
                    if (role.equals(party.path("role").asString("")) && party.path("account").isString()) {
                        accounts.add(party.path("account").asString());
                    }
                }
            }
        }
        return new ArrayList<>(accounts);
    }

    /** The found customer records, those of the hit parties first. */
    static List<Document> order(JsonNode parsed, List<JsonNode> hits, List<Document> found) {
        List<String> first = hitAccounts(parsed, hits);
        List<Document> out = new ArrayList<>(found);
        out.sort(Comparator.comparingInt((Document d) -> {
            int i = first.indexOf(d.getString("account_number"));
            return i < 0 ? Integer.MAX_VALUE : i;
        }));
        return out;
    }
}
