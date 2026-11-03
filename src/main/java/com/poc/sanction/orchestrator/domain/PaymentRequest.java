package com.poc.sanction.orchestrator.domain;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.index.CompoundIndexes;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

/**
 * One document per payment; {@code _id} is the request id. The three status fields stay separate
 * (state, screening_outcome, disposition) and {@code payment_version} rises by one on every change.
 */
@Document("payment_requests")
@CompoundIndexes(@CompoundIndex(name = "source_txn_uq", def = "{'source_system': 1, 'txn_ref': 1}", unique = true))
public record PaymentRequest(
        @Id String requestId,
        @Indexed(unique = true) @Field("payment_id") String paymentId,
        @Field("source_system") String sourceSystem,
        @Field("txn_ref") String txnRef,
        @Field("format") String format,
        @Field("state") PaymentState state,
        @Field("screening_outcome") String screeningOutcome,
        @Field("disposition") String disposition,
        @Field("payment_version") long paymentVersion,
        @Field("ai_level") String aiLevel,
        @Field("floors") List<String> floors,
        @Field("security_event") boolean securityEvent,
        @Field("reason_code") String reasonCode,
        @Field("review_tier") String reviewTier,
        @Field("case_id") String caseId,
        @Field("applied_decision_id") String appliedDecisionId,
        @Field("rfi_due_at") Instant rfiDueAt,
        @Field("traceparent") String traceparent,
        @Field("original_message") Map<String, Object> originalMessage,
        @Field("parsed_message") Map<String, Object> parsedMessage,
        @Field("inbound_event") Map<String, Object> inboundEvent,
        @Field("created_at") Instant createdAt,
        @Field("updated_at") Instant updatedAt) {

    public static PaymentRequest received(String requestId, String paymentId, String sourceSystem, String txnRef,
                                          String format, String traceparent, Map<String, Object> original,
                                          Map<String, Object> inboundEvent, Instant now) {
        return new PaymentRequest(requestId, paymentId, sourceSystem, txnRef, format, PaymentState.RECEIVED, null,
                null, 1, null, List.of(), false, null, "NONE", null, null, null, traceparent, original, null,
                inboundEvent, now, now);
    }
}
