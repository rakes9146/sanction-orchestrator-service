package com.poc.sanction.orchestrator.dto;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;

/** Payload of screening.request.v1 with request_kind INITIAL (sample 02). */
public record ScreeningRequestPayload(
        String requestKind,
        String replyTopic,
        String sourceSystem,
        String txnRef,
        String format,
        int timeoutMs,
        CanonicalPayment parsedMessage) {
}
