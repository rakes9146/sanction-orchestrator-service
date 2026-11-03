package com.poc.sanction.orchestrator.dto;

/** Payload of review.status.v1 (sample 11): was the officer's decision applied? */
public record ReviewStatusPayload(
        String decisionId,
        String caseId,
        String result,
        String reasonNotApplied,
        String paymentState,
        long paymentVersion) {
}
