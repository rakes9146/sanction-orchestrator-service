package com.poc.sanction.orchestrator.messaging;

/** Topic names and consumer groups from shared-contracts section 5. */
public final class Topics {

    public static final String PAYMENTS_INBOUND = "payments.inbound.v1";
    public static final String SCREENING_REQUEST = "screening.request.v1";
    public static final String SCREENING_RESULT = "screening.result.v1";
    public static final String AI_REVIEW_REQUEST = "ai.review.request.v1";
    public static final String AI_REVIEW_RESULT = "ai.review.result.v1";
    public static final String REVIEW_REQUESTED = "review.requested.v1";
    public static final String REVIEW_DECISION = "review.decision.command.v1";
    public static final String REVIEW_STATUS = "review.status.v1";
    public static final String PAYMENT_STATUS = "payment.status.v1";
    public static final String AUDIT_EVENTS = "audit.events.v1";
    public static final String DLQ = "orchestrator.dlq.v1";

    public static final String GROUP_INBOUND = "orch-inbound";
    public static final String GROUP_SCREENING_RESULT = "orch-screening-result";
    public static final String GROUP_AI_RESULT = "orch-ai-result";
    public static final String GROUP_REVIEW_DECISION = "orch-review-decision";

    public static final String SERVICE = "sanction-orchestrator";
    public static final String PRODUCER = SERVICE + "@1.0.0";

    private Topics() {
    }
}
