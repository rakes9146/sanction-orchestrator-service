package com.poc.sanction.orchestrator.repository;

import java.time.Clock;
import org.bson.Document;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

/** Collection {@code processed_events}: unique {consumer, event_id}, so a duplicate delivery fails the insert. */
@Repository
public class ProcessedEventRepository {

    public static final String COLLECTION = "processed_events";

    private final ReactiveMongoTemplate mongo;
    private final Clock clock;

    public ProcessedEventRepository(ReactiveMongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    /** Errors with DuplicateKeyException when this consumer already handled the event. */
    public Mono<Void> markProcessed(String consumer, String eventId) {
        Document d = new Document("_id", consumer + ":" + eventId).append("consumer", consumer)
                .append("event_id", eventId).append("processed_at", clock.instant());
        return mongo.insert(d, COLLECTION).then();
    }
}
