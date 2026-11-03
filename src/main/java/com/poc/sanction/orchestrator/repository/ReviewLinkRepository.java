package com.poc.sanction.orchestrator.repository;

import java.time.Clock;
import java.util.List;
import org.bson.Document;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

/** Collection {@code review_links}: one row per L3 / QA case, with the idempotency keys already applied. */
@Repository
public class ReviewLinkRepository {

    public static final String COLLECTION = "review_links";

    private final ReactiveMongoTemplate mongo;
    private final Clock clock;

    public ReviewLinkRepository(ReactiveMongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    /** Creates the case, or refreshes it (RFI return) without losing the idempotency keys already applied. */
    public Mono<Void> open(String caseId, String requestId, String paymentId, String tier, long paymentVersion) {
        Update u = new Update().set("case_id", caseId).set("request_id", requestId).set("payment_id", paymentId)
                .set("tier", tier).set("status", "OPEN").set("payment_version", paymentVersion)
                .setOnInsert("applied_keys", List.of()).setOnInsert("created_at", clock.instant());
        return mongo.upsert(Query.query(Criteria.where("_id").is(caseId)), u, COLLECTION).then();
    }

    public Mono<Document> findByCaseId(String caseId) {
        return mongo.findOne(Query.query(Criteria.where("_id").is(caseId)), Document.class, COLLECTION);
    }

    /** Records an applied decision and its idempotency key. */
    public Mono<Void> recordApplied(String caseId, String idempotencyKey, String decisionId, String decision) {
        Update u = new Update().push("applied_keys", idempotencyKey).set("last_decision_id", decisionId)
                .set("last_decision", decision).set("status", "DECIDED");
        return mongo.updateFirst(Query.query(Criteria.where("_id").is(caseId)), u, COLLECTION).then();
    }

    /** Reopens the case when an RFI returns the payment to L3. */
    public Mono<Void> reopen(String caseId, long paymentVersion) {
        Update u = new Update().set("status", "OPEN").set("payment_version", paymentVersion);
        return mongo.updateFirst(Query.query(Criteria.where("_id").is(caseId)), u, COLLECTION).then();
    }
}
