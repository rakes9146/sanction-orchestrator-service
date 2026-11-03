package com.poc.sanction.orchestrator.tracking;

import com.poc.sanction.orchestrator.outbox.OutboundEvent;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Counts every message the service sends and receives (collection {@code message_tracking}).
 * Rows are for messages WE SEND: SENT -> ACKED -> RESPONSE_RECEIVED, or FAILED / TIMED_OUT. Consumed events are not stored here
 * (processed_events and the audit trail cover them). A finished row gets {@code finished_at}; a TTL index removes it after the retention period.
 * The row id is "SENT:" + event_id, so a re-send of the same event (same event_id) updates one row.
 */
@Component
public class MessageTracker {

    public static final String COLLECTION = "message_tracking";
    public static final String SENT = "SENT";
    public static final String ACKED = "ACKED";
    public static final String RESPONSE_RECEIVED = "RESPONSE_RECEIVED";
    public static final String FAILED = "FAILED";
    public static final String TIMED_OUT = "TIMED_OUT";

    private final ReactiveMongoTemplate mongo;
    private final Clock clock;

    public MessageTracker(ReactiveMongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    private static Query byId(String id) {
        return Query.query(Criteria.where("_id").is(id));
    }

    /** Written before every send attempt. */
    public Mono<Void> recordSending(OutboundEvent e, int attempt) {
        Update u = new Update()
                .set("request_id", e.requestId()).set("payment_id", e.paymentId()).set("topic", e.topic())
                .set("direction", "SENT").set("event_id", e.eventId()).set("event_type", e.eventType())
                .set("expects_response", e.expectsResponse()).set("attempt", attempt).set("status", SENT)
                .setOnInsert("sent_at", Instant.now(clock)).setOnInsert("resend_count", 0);
        return mongo.upsert(byId("SENT:" + e.eventId()), u, COLLECTION).then();
    }

    public Mono<Void> markAcked(String eventId, int partition, long offset) {
        Update u = new Update().set("status", ACKED).set("acked_at", Instant.now(clock))
                .set("partition", partition).set("offset", offset);
        // an event nobody answers (audit, payment.status) is finished once the broker has it; only requests wait for a response
        Query noResponseExpected = byId("SENT:" + eventId).addCriteria(Criteria.where("expects_response").is(false));
        return mongo.updateFirst(byId("SENT:" + eventId), u, COLLECTION)
                .then(mongo.updateFirst(noResponseExpected, new Update().set("finished_at", Instant.now(clock)), COLLECTION))
                .then();
    }

    public Mono<Void> markFailed(String eventId) {
        return mongo.updateFirst(byId("SENT:" + eventId), new Update().set("status", FAILED).set("finished_at", Instant.now(clock)),
                COLLECTION).then();
    }

    /** The response consumer calls this with the response's causation_id (= the request's event_id). */
    public Mono<Void> markResponse(String requestEventId, String responseEventId) {
        if (requestEventId == null) {
            return Mono.empty();
        }
        Query open = byId("SENT:" + requestEventId)
                .addCriteria(Criteria.where("status").in(SENT, ACKED));
        Update u = new Update().set("status", RESPONSE_RECEIVED).set("response_event_id", responseEventId)
                .set("response_at", Instant.now(clock))
                .set("finished_at", Instant.now(clock));
        return mongo.updateFirst(open, u, COLLECTION).then();
    }

    /** Requests that were acked by the broker but not answered within {@code timeoutMs}. */
    public Flux<Document> findOverdue(String topic, long timeoutMs) {
        Instant cutoff = Instant.now(clock).minusMillis(timeoutMs);
        Query q = Query.query(Criteria.where("direction").is("SENT").and("topic").is(topic)
                .and("expects_response").is(true).and("status").is(ACKED).and("acked_at").lt(cutoff));
        return mongo.find(q, Document.class, COLLECTION);
    }

    /** Guarded: only one caller wins the ACKED -> TIMED_OUT move. */
    public Mono<Boolean> markTimedOut(String eventId) {
        Query q = byId("SENT:" + eventId).addCriteria(Criteria.where("status").is(ACKED));
        return mongo.updateFirst(q, new Update().set("status", TIMED_OUT).set("timed_out_at", Instant.now(clock))
                        .set("finished_at", Instant.now(clock)),
                COLLECTION).map(r -> r.getModifiedCount() > 0);
    }

    /** Guarded: one re-send per request; keeps the row ACKED with a fresh clock. */
    public Mono<Boolean> markResent(String eventId) {
        Query q = byId("SENT:" + eventId)
                .addCriteria(Criteria.where("status").is(ACKED).and("resend_count").is(0));
        Update u = new Update().set("resend_count", 1).set("acked_at", Instant.now(clock));
        return mongo.updateFirst(q, u, COLLECTION).map(r -> r.getModifiedCount() > 0);
    }

    public Flux<Document> forRequest(String requestId) {
        return mongo.find(Query.query(Criteria.where("request_id").is(requestId)).with(Sort.by("sent_at")),
                Document.class, COLLECTION);
    }

    /** Counts per topic and per direction / status, plus totals. */
    public Mono<Map<String, Object>> summary() {
        Aggregation agg = Aggregation.newAggregation(
                Aggregation.group("topic", "direction", "status").count().as("n"));
        return mongo.aggregate(agg, COLLECTION, Document.class).collectList().map(MessageTracker::toSummary);
    }

    public static Map<String, Object> toSummary(List<Document> rows) {
        Map<String, Map<String, Integer>> perTopic = new LinkedHashMap<>();
        Map<String, Integer> total = new LinkedHashMap<>();
        for (String k : List.of("sent", "acked", "answered", "failed", "timed_out")) {
            total.put(k, 0);
        }
        List<Document> sorted = new ArrayList<>(rows);
        sorted.sort((a, b) -> String.valueOf(a.get("_id")).compareTo(String.valueOf(b.get("_id"))));
        for (Document r : sorted) {
            Document id = r.get("_id", Document.class);
            String topic = id.getString("topic");
            String status = id.getString("status");
            int n = r.getInteger("n", 0);
            Map<String, Integer> t = perTopic.computeIfAbsent(topic, x -> new LinkedHashMap<>());
            if ("SENT".equals(id.getString("direction"))) {
                // a message that was sent counts once as "sent"; its status says how far it got
                bump(t, "sent", n);
                bump(total, "sent", n);
                String key = switch (status) {
                    case ACKED -> "acked";
                    case RESPONSE_RECEIVED -> "answered";
                    case FAILED -> "failed";
                    case TIMED_OUT -> "timed_out";
                    default -> null;
                };
                if (key != null) {
                    bump(t, key, n);
                    bump(total, key, n);
                }
                // answered and timed-out messages were acked by the broker first
                if (RESPONSE_RECEIVED.equals(status) || TIMED_OUT.equals(status)) {
                    bump(t, "acked", n);
                    bump(total, "acked", n);
                }
            }
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("total", total);
        out.put("per_topic", perTopic);
        return out;
    }

    private static void bump(Map<String, Integer> m, String key, int n) {
        m.merge(key, n, Integer::sum);
    }
}
