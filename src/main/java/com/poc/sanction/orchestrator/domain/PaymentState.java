package com.poc.sanction.orchestrator.domain;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/** Payment lifecycle states (shared-contracts section 7). There is no REVIEW_PENDING_L2: L1 and L2 are AI passes. */
public enum PaymentState {
    RECEIVED, SCREENING, SCREENING_INCOMPLETE, AI_REVIEW, REVIEW_PENDING_L3, RFI_PENDING,
    RELEASED, REJECTED, BLOCKED, VALIDATION_FAILED, PROCESSING_ERROR;

    private static final Set<PaymentState> TERMINAL = EnumSet.of(RELEASED, REJECTED, BLOCKED, VALIDATION_FAILED);

    /** Allowed transitions; anything else is rejected and audited as ILLEGAL_TRANSITION. */
    private static final Map<PaymentState, Set<PaymentState>> ALLOWED = Map.of(
            RECEIVED, EnumSet.of(VALIDATION_FAILED, SCREENING),
            SCREENING, EnumSet.of(RELEASED, AI_REVIEW, SCREENING_INCOMPLETE, PROCESSING_ERROR),
            SCREENING_INCOMPLETE, EnumSet.of(REVIEW_PENDING_L3),
            AI_REVIEW, EnumSet.of(RELEASED, REVIEW_PENDING_L3, PROCESSING_ERROR),
            REVIEW_PENDING_L3, EnumSet.of(RELEASED, REJECTED, BLOCKED, RFI_PENDING),
            RFI_PENDING, EnumSet.of(REVIEW_PENDING_L3, RELEASED, REJECTED, BLOCKED),
            PROCESSING_ERROR, EnumSet.of(REVIEW_PENDING_L3));

    public boolean isTerminal() {
        return TERMINAL.contains(this);
    }

    public boolean canMoveTo(PaymentState next) {
        return ALLOWED.getOrDefault(this, Set.of()).contains(next);
    }
}
