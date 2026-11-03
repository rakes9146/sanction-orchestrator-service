package com.poc.sanction.orchestrator.messaging;

import tools.jackson.databind.JsonNode;

/** Read access to the envelope fields every handler needs. */
public record Env(JsonNode root) {

    public String eventId() {
        return text("event_id");
    }

    public String eventType() {
        return text("event_type");
    }

    public String paymentId() {
        return text("payment_id");
    }

    /** The request id; null only on payments.inbound.v1. */
    public String requestId() {
        return text("screening_request_id");
    }

    public String causationId() {
        return text("causation_id");
    }

    public String traceparent() {
        return root.path("trace_context").path("traceparent").asString(null);
    }

    public JsonNode payload() {
        return root.path("payload");
    }

    /** Request id that must be present for every topic except payments.inbound.v1. */
    public String requiredRequestId() {
        String id = requestId();
        if (id == null) {
            throw new PoisonEventException("missing envelope field: screening_request_id");
        }
        return id;
    }

    private String text(String field) {
        JsonNode v = root.path(field);
        return v.isString() ? v.asString() : null;
    }
}
