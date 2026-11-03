package com.poc.sanction.orchestrator.repository;

import org.bson.Document;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

/** Collections {@code screening_results} and {@code ai_results}: the full response payload, one per request id. */
@Repository
public class StageResultRepository {

    public static final String SCREENING = "screening_results";
    public static final String AI = "ai_results";

    private final ReactiveMongoTemplate mongo;

    public StageResultRepository(ReactiveMongoTemplate mongo) {
        this.mongo = mongo;
    }

    /** Stores (or replaces, for a re-sent request) the payload as received. */
    public Mono<Void> save(String collection, String requestId, String paymentId, String eventId, String payloadJson) {
        Document d = new Document("_id", requestId).append("request_id", requestId).append("payment_id", paymentId)
                .append("event_id", eventId).append("payload", Document.parse(payloadJson));
        return mongo.save(d, collection).then();
    }

    public Mono<Document> find(String collection, String requestId) {
        return mongo.findOne(Query.query(Criteria.where("_id").is(requestId)), Document.class, collection);
    }
}
