package com.poc.sanction.orchestrator.dto;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/**
 * Payload of review.requested.v1 (sample 09). {@code tier} is L3, or QA for an AI clear to be validated (payment not held).
 * {@code aiLevel} is the AI level that produced the result (L1 = cleared on the score alone, L2 = cleared after the L2 pass); null when no AI result.
 */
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
        String dueAt,
        String aiLevel) {

    public record Reason(String code, String text) {
    }
}
