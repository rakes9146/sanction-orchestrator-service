package com.poc.sanction.orchestrator.outbox;

import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.util.Ids;
import java.time.Clock;
import java.time.Instant;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/** Wraps a payload in the shared envelope (shared-contracts section 4). */
@Component
public class EventFactory {

    private final ObjectMapper mapper;
    private final Clock clock;

    public EventFactory(ObjectMapper mapper, Clock clock) {
        this.mapper = mapper;
        this.clock = clock;
    }

    public OutboundEvent create(String topic, String eventType, String paymentId, String requestId,
                                String causationId, String inboundTraceparent, Object payload,
                                boolean expectsResponse) {
        Instant now = clock.instant();
        String eventId = Ids.uuidV7(now);
        String traceparent = nextTraceparent(inboundTraceparent);
        ObjectNode env = mapper.createObjectNode();
        env.put("event_id", eventId);
        env.put("event_type", eventType);
        env.put("event_version", 1);
        env.put("correlation_id", paymentId);
        env.put("causation_id", causationId);
        env.put("payment_id", paymentId);
        env.put("screening_request_id", requestId);
        env.put("producer", Topics.PRODUCER);
        env.put("timestamp", Ids.timestamp(now));
        env.put("schema_version", "1.0.0");
        env.putObject("trace_context").put("traceparent", traceparent);
        env.set("payload", mapper.valueToTree(payload));
        return new OutboundEvent(eventId, eventType, topic, paymentId, paymentId, requestId, traceparent,
                env.toString(), expectsResponse);
    }

    /** Keeps the trace id of the inbound message and starts a new span; makes a fresh trace if none came in. */
    static String nextTraceparent(String inbound) {
        String traceId = null;
        if (inbound != null) {
            String[] parts = inbound.split("-");
            if (parts.length == 4 && parts[1].length() == 32) {
                traceId = parts[1];
            }
        }
        if (traceId == null) {
            traceId = Ids.uuidV7(Instant.now()).replace("-", "");
        }
        return "00-" + traceId + "-" + Ids.spanId() + "-01";
    }
}
