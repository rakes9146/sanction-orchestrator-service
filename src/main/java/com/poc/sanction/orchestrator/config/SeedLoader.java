package com.poc.sanction.orchestrator.config;

import java.io.InputStream;
import java.time.Duration;
import java.util.List;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.index.Index;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Start-up job: creates the indexes and fills the reference collections (format_configs, customer_master, good_guys)
 * from {@code resources/seed/*.json} when they are empty. Runs before the consumers start (lowest phase). This is
 * infrastructure code, so it is allowed to wait for the database once at start-up.
 */
@Component
public class SeedLoader implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeedLoader.class);

    private final ReactiveMongoTemplate mongo;
    private final ObjectMapper mapper;
    private final long retentionDays;
    private boolean running;

    public SeedLoader(ReactiveMongoTemplate mongo, ObjectMapper mapper,
                      @org.springframework.beans.factory.annotation.Value("${RETENTION_DAYS:7}") long retentionDays) {
        this.mongo = mongo;
        this.mapper = mapper;
        this.retentionDays = retentionDays;
    }

    @Override
    public int getPhase() {
        return Integer.MIN_VALUE + 100;
    }

    @Override
    public void start() {
        createIndexes();
        seed("format_configs", "seed/format_configs.json");
        seed("customer_master", "seed/customer_master.json");
        seed("good_guys", "seed/good_guys.json");
        running = true;
    }

    private void createIndexes() {
        index("message_tracking", new Index().on("request_id", Sort.Direction.ASC));
        index("message_tracking", new Index().on("topic", Sort.Direction.ASC).on("status", Sort.Direction.ASC));
        index("message_tracking", new Index().on("status", Sort.Direction.ASC).on("sent_at", Sort.Direction.ASC));
        index("outbox", new Index().on("status", Sort.Direction.ASC).on("created_at", Sort.Direction.ASC));
        index("outbox", new Index().on("event_id", Sort.Direction.ASC));
        // Clean-up by the database itself (TTL): only rows that HAVE the date field expire. An outbox row gets published_at when it is sent,
        // a tracking row gets finished_at when it is answered / failed / timed out - so unsent or still-waiting rows are never removed.
        ttlIndex("outbox", "published_at");
        ttlIndex("message_tracking", "finished_at");
        purgeLegacyReceivedRows();
        index("customer_master", new Index().on("account_number", Sort.Direction.ASC));
        index("format_configs", new Index().on("format", Sort.Direction.ASC).unique());
        index("review_links", new Index().on("request_id", Sort.Direction.ASC));
        // payment_requests indexes come from the @Document annotations (auto-index-creation)
        mongo.indexOps(com.poc.sanction.orchestrator.domain.PaymentRequest.class);
    }

    /** (Re)creates a TTL index; if the retention changed, the old one is dropped first (MongoDB cannot alter it with createIndex). */
    private void ttlIndex(String collection, String field) {
        String name = field + "_ttl";
        var ops = mongo.indexOps(collection);
        Index wanted = new Index().on(field, Sort.Direction.ASC).named(name).expire(Duration.ofDays(retentionDays));
        try {
            ops.createIndex(wanted).block(Duration.ofSeconds(30));
        } catch (RuntimeException conflict) {
            ops.dropIndex(name).block(Duration.ofSeconds(30));
            ops.createIndex(wanted).block(Duration.ofSeconds(30));
        }
        log.info("ttl index {}.{} expires rows after {} days", collection, field, retentionDays);
    }

    /** Older versions stored a RECEIVED row for every consumed event; nothing reads them any more. */
    private void purgeLegacyReceivedRows() {
        Long removed = mongo.remove(new org.springframework.data.mongodb.core.query.Query(
                        org.springframework.data.mongodb.core.query.Criteria.where("direction").is("RECEIVED")), "message_tracking")
                .map(r -> r.getDeletedCount()).block(Duration.ofSeconds(60));
        if (removed != null && removed > 0) {
            log.info("removed {} legacy RECEIVED rows from message_tracking", removed);
        }
    }

    private void index(String collection, Index index) {
        mongo.indexOps(collection).createIndex(index).block(Duration.ofSeconds(30));
    }

    @SuppressWarnings("unchecked")
    private void seed(String collection, String resource) {
        Long existing = mongo.count(new org.springframework.data.mongodb.core.query.Query(), collection)
                .block(Duration.ofSeconds(30));
        if (existing != null && existing > 0) {
            return;
        }
        try (InputStream in = new ClassPathResource(resource).getInputStream()) {
            List<java.util.Map<String, Object>> rows = mapper.readValue(in, List.class);
            if (!rows.isEmpty()) {
                mongo.insert(rows.stream().map(Document::new).toList(), collection).collectList()
                        .block(Duration.ofSeconds(30));
            }
            log.info("seeded {} with {} rows", collection, rows.size());
        } catch (java.io.IOException e) {
            throw new IllegalStateException("cannot read seed " + resource, e);
        }
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
