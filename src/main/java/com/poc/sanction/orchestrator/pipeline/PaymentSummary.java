package com.poc.sanction.orchestrator.pipeline;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The few payment details a screen shows (amount, debtor and creditor name), taken from the parsed message. */
final class PaymentSummary {

    private PaymentSummary() {
    }

    static Map<String, String> amount(Map<String, Object> parsed) {
        Map<String, String> out = new LinkedHashMap<>();
        if (parsed != null && parsed.get("amount") instanceof Map<?, ?> a) {
            out.put("value", text(a.get("value")));
            out.put("currency", text(a.get("currency")));
        }
        return out;
    }

    static Map<String, String> parties(Map<String, Object> parsed) {
        Map<String, String> out = new LinkedHashMap<>();
        if (parsed != null && parsed.get("parties") instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Map<?, ?> p) {
                    if ("DEBTOR".equals(p.get("role"))) {
                        out.put("debtor", text(p.get("name")));
                    } else if ("CREDITOR".equals(p.get("role"))) {
                        out.put("creditor", text(p.get("name")));
                    }
                }
            }
        }
        return out;
    }

    private static String text(Object value) {
        return value == null ? null : String.valueOf(value);
    }
}
