package com.poc.sanction.orchestrator.dto;

/** Payload of payment.status.v1 (PaymentStatusChanged); see references/event-samples/12_payment.status.v1.json. */
public record PaymentStatusPayload(
        String txnRef,
        String sourceSystem,
        String state,
        String previousState,
        boolean isTerminal,
        String disposition,
        String reasonCode,
        String screeningOutcome,
        String reviewTier,
        String aiLevel,
        long paymentVersion,
        String alertId,
        String appliedDecisionId) {
}
