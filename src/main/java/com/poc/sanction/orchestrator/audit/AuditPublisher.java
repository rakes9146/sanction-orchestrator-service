package com.poc.sanction.orchestrator.audit;

import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.outbox.EventFactory;
import com.poc.sanction.orchestrator.outbox.OutboundEvent;
import com.poc.sanction.orchestrator.outbox.OutboxRepository;
import com.poc.sanction.orchestrator.util.Ids;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

/**
 * Emits one audit event per meaningful step (service skill section 10). Events go through the outbox, so when the
 * caller runs inside a transaction the audit row commits or rolls back together with the state change.
 * Audit events carry a payload_hash, never the full message.
 */
@Component
public class AuditPublisher {

    /** Who and what an audit event is about. */
    public record Ctx(String requestId, String paymentId, String causationId, String traceparent) {
    }

    private static final int MAX_SUMMARY = 200;

    private final EventFactory events;
    private final OutboxRepository outbox;
    private final ObjectMapper mapper;
    private final Clock clock;

    public AuditPublisher(EventFactory events, OutboxRepository outbox, ObjectMapper mapper, Clock clock) {
        this.events = events;
        this.outbox = outbox;
        this.mapper = mapper;
        this.clock = clock;
    }

    public Mono<Void> record(Ctx ctx, String action, String stage, String outcome, String summary,
                             Map<String, Object> details) {
        return record(ctx, action, stage, outcome, "SYSTEM", Topics.SERVICE, summary, details);
    }

    public Mono<Void> record(Ctx ctx, String action, String stage, String outcome, String actorType,
                             String actorId, String summary, Map<String, Object> details) {
        return Mono.defer(() -> outbox.enqueue(build(ctx, action, stage, outcome, actorType, actorId, summary, details)));
    }

    private OutboundEvent build(Ctx ctx, String action, String stage, String outcome, String actorType,
                                String actorId, String summary, Map<String, Object> details) {
        Map<String, Object> safeDetails = details == null ? Map.of() : details;
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("audit_event_id", "aud_" + Ids.ulid(clock.instant()));
        payload.put("service", Topics.SERVICE);
        payload.put("action", action);
        payload.put("stage", stage);
        payload.put("outcome", outcome);
        payload.put("actor", Map.of("type", actorType, "id", actorId));
        payload.put("summary", summary.length() > MAX_SUMMARY ? summary.substring(0, MAX_SUMMARY) : summary);
        payload.put("payload_hash", "sha256:" + sha256(mapper.writeValueAsString(safeDetails)));
        payload.put("details", safeDetails);
        payload.put("occurred_at", Ids.timestamp(clock.instant()));
        return events.create(Topics.AUDIT_EVENTS, "AuditEventRecorded", ctx.paymentId(), ctx.requestId(),
                ctx.causationId(), ctx.traceparent(), payload, false);
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
