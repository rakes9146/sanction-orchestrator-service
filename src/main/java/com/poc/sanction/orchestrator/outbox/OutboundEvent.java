package com.poc.sanction.orchestrator.outbox;

/**
 * A finished event envelope waiting to be sent. {@code json} is the exact text that goes on Kafka and is stored
 * as-is in the outbox, so a re-publish after a crash sends identical bytes with the same event_id.
 *
 * @param expectsResponse true for requests that a downstream service answers (tracked, watched for timeout)
 */
public record OutboundEvent(
        String eventId,
        String eventType,
        String topic,
        String key,
        String paymentId,
        String requestId,
        String traceparent,
        String json,
        boolean expectsResponse) {
}
