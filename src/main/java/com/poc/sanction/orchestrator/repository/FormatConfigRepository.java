package com.poc.sanction.orchestrator.repository;

import org.bson.Document;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

/** Collection {@code format_configs}: which formats are supported. A format is enabled by a row, not by code. */
@Repository
public class FormatConfigRepository {

    public static final String COLLECTION = "format_configs";

    private final ReactiveMongoTemplate mongo;

    public FormatConfigRepository(ReactiveMongoTemplate mongo) {
        this.mongo = mongo;
    }

    public Mono<Document> findEnabled(String format) {
        return mongo.findOne(Query.query(Criteria.where("format").is(format).and("enabled").is(true)),
                Document.class, COLLECTION);
    }
}
