package com.poc.sanction.orchestrator.outbox;

import com.poc.sanction.orchestrator.util.Ids;
import java.time.Clock;
import java.time.Instant;
import org.bson.Document;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Collection {@code outbox}: events that must be sent, written in the same transaction as the state change. */
@Repository
public class OutboxRepository {

    public static final String COLLECTION = "outbox";
    public static final String PENDING = "PENDING";
    public static final String PUBLISHED = "PUBLISHED";
    public static final String FAILED = "FAILED";

    private final ReactiveMongoTemplate mongo;
    private final Clock clock;

    public OutboxRepository(ReactiveMongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    public Mono<Void> enqueue(OutboundEvent e) {
        Document row = new Document("_id", "obx_" + Ids.ulid(clock.instant()))
                .append("status", PENDING)
                .append("topic", e.topic())
                .append("key", e.key())
                .append("event_id", e.eventId())
                .append("event_type", e.eventType())
                .append("payment_id", e.paymentId())
                .append("request_id", e.requestId())
                .append("traceparent", e.traceparent())
                .append("event_json", e.json())
                .append("expects_response", e.expectsResponse())
                .append("attempts", 0)
                .append("created_at", clock.instant());
        return mongo.insert(row, COLLECTION).then();
    }

    /** Oldest first, so events of one payment keep their order. */
    public Flux<Document> findPending(int limit) {
        Query q = new Query(Criteria.where("status").is(PENDING)).with(Sort.by("created_at", "_id")).limit(limit);
        return mongo.find(q, Document.class, COLLECTION);
    }

    public Flux<Document> findByEventId(String eventId) {
        return mongo.find(new Query(Criteria.where("event_id").is(eventId)).with(Sort.by("created_at")),
                Document.class, COLLECTION);
    }

    public Mono<Void> markPublished(String id, int partition, long offset, int attempts) {
        Update u = new Update().set("status", PUBLISHED).set("partition", partition).set("offset", offset)
                .set("attempts", attempts).set("published_at", Instant.now(clock));
        return mongo.updateFirst(Query.query(Criteria.where("_id").is(id)), u, COLLECTION).then();
    }

    public Mono<Void> markFailed(String id, String reason, int attempts) {
        Update u = new Update().set("status", FAILED).set("failure", reason).set("attempts", attempts);
        return mongo.updateFirst(Query.query(Criteria.where("_id").is(id)), u, COLLECTION).then();
    }
}
