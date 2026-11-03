package com.poc.sanction.orchestrator.repository;

import java.time.Clock;
import org.bson.Document;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

/** Collection {@code good_guys}: approved party + account + bank id + watchlist entry combinations (PA-01). */
@Repository
public class GoodGuyRepository {

    public static final String COLLECTION = "good_guys";

    private final ReactiveMongoTemplate mongo;
    private final Clock clock;

    public GoodGuyRepository(ReactiveMongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    /** Finds a non-expired record for exactly this combination. A missing expires_at means no expiry. */
    public Mono<Document> find(String partyName, String account, String bankId, String watchlistEntryId) {
        Criteria c = Criteria.where("party_name").is(partyName).and("account").is(account)
                .and("bank_id").is(bankId).and("watchlist_entry_id").is(watchlistEntryId)
                .orOperator(Criteria.where("expires_at").is(null), Criteria.where("expires_at").gt(clock.instant()));
        return mongo.findOne(Query.query(c), Document.class, COLLECTION);
    }
}
