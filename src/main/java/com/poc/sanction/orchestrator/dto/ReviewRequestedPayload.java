package com.poc.sanction.orchestrator.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/** Payload of review.requested.v1 (sample 09). {@code tier} is L3, or QA for a sampled AI clear (payment not held). */
@JsonInclude(JsonInclude.Include.ALWAYS)
public record ReviewRequestedPayload(
        String caseId,
        String tier,
        String priority,
        long paymentVersion,
        String sourceSystem,
        String txnRef,
        String format,
        Map<String, String> amount,
        Map<String, String> parties,
        List<Reason> reasons,
        String screeningOutcome,
        List<String> floors,
        Double alertScore,
        String aiSummaryRef,
        JsonNode casePack,
        List<JsonNode> hits,
        String dueAt) {

    public record Reason(String code, String text) {
    }
}
