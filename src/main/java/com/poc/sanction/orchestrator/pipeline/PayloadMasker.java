package com.poc.sanction.orchestrator.pipeline;

import java.util.regex.Pattern;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * PA-04: masks account numbers and PAN to the last 4 characters and removes Aadhaar-like 12-digit numbers. The
 * masked copy is the only version that goes into ai.review.request.v1. Works on a deep copy; the input is untouched.
 */
@Component
public class PayloadMasker {

    private static final Pattern AADHAAR = Pattern.compile("\\b\\d{4}\\s?\\d{4}\\s?\\d{4}\\b");
    private static final Pattern PAN = Pattern.compile("\\b[A-Z]{5}\\d{4}[A-Z]\\b");
    private static final Pattern LONG_NUMBER = Pattern.compile("\\b\\d{9,18}\\b");

    public ObjectNode mask(JsonNode parsedMessage) {
        ObjectNode copy = (ObjectNode) parsedMessage.deepCopy();
        for (JsonNode party : array(copy, "parties")) {
            maskField((ObjectNode) party, "account");
            for (JsonNode id : array(party, "identifiers")) {
                maskField((ObjectNode) id, "value");
            }
        }
        for (JsonNode ft : array(copy, "free_text")) {
            maskField((ObjectNode) ft, "value");
        }
        for (JsonNode f : array(copy, "screenable_fields")) {
            ObjectNode field = (ObjectNode) f;
            if ("ACCOUNT".equals(field.path("kind").asString(""))) {
                field.put("value", mask(field.path("value").asString("")));
            } else {
                maskField(field, "value");
            }
        }
        return copy;
    }

    private static Iterable<JsonNode> array(JsonNode node, String name) {
        JsonNode a = node.path(name);
        return a.isArray() ? (ArrayNode) a : java.util.List.of();
    }

    /** Free text and identifier values: strip Aadhaar-like numbers, then mask PAN and long digit runs. */
    private static void maskField(ObjectNode node, String field) {
        JsonNode v = node.path(field);
        if (!v.isString()) {
            return;
        }
        String text = v.asString();
        if (field.equals("account")) {
            node.put(field, mask(text));
            return;
        }
        text = AADHAAR.matcher(text).replaceAll("[REMOVED]");
        text = PAN.matcher(text).replaceAll(m -> mask(m.group()));
        text = LONG_NUMBER.matcher(text).replaceAll(m -> mask(m.group()));
        node.put(field, text);
    }

    /** "900000001001" -> "****1001". */
    static String mask(String value) {
        if (value == null || value.length() <= 4) {
            return "****";
        }
        return "****" + value.substring(value.length() - 4);
    }
}
