package com.poc.sanction.orchestrator.repository;

import java.util.Collection;
import org.bson.Document;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

/** Collection {@code customer_master}: our customers only, seeded with synthetic data, never filled from Kafka. */
@Repository
public class CustomerRepository {

    public static final String COLLECTION = "customer_master";

    private final ReactiveMongoTemplate mongo;

    public CustomerRepository(ReactiveMongoTemplate mongo) {
        this.mongo = mongo;
    }

    public Mono<Document> findByAnyAccount(Collection<String> accountNumbers) {
        if (accountNumbers.isEmpty()) {
            return Mono.empty();
        }
        return mongo.findOne(Query.query(Criteria.where("account_number").in(accountNumbers)), Document.class,
                COLLECTION);
    }
}
