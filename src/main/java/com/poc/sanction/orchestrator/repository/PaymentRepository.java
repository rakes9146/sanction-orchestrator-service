package com.poc.sanction.orchestrator.repository;

import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import java.time.Instant;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Collection {@code payment_requests}. Updates only through the version-guarded {@link #updateGuarded}. */
@Repository
public class PaymentRepository {

    private final ReactiveMongoTemplate mongo;

    public PaymentRepository(ReactiveMongoTemplate mongo) {
        this.mongo = mongo;
    }

    public Mono<PaymentRequest> insert(PaymentRequest request) {
        return mongo.insert(request);
    }

    public Mono<PaymentRequest> findByRequestId(String requestId) {
        return mongo.findById(requestId, PaymentRequest.class);
    }

    public Mono<PaymentRequest> findByPaymentId(String paymentId) {
        return mongo.findOne(Query.query(Criteria.where("payment_id").is(paymentId)), PaymentRequest.class);
    }

    /** RFI payments whose reply window has passed. */
    public Flux<PaymentRequest> findRfiDue(Instant now) {
        return mongo.find(Query.query(Criteria.where("state").is(PaymentState.RFI_PENDING.name())
                .and("rfi_due_at").lte(now)), PaymentRequest.class);
    }

    /**
     * findOneAndUpdate on {_id, payment_version: n}; bumps the version. Errors with {@link StaleVersionException}
     * when the document moved on.
     */
    public Mono<PaymentRequest> updateGuarded(PaymentRequest current, Update update) {
        Query guard = Query.query(Criteria.where("_id").is(current.requestId())
                .and("payment_version").is(current.paymentVersion()));
        return mongo.findAndModify(guard, update.inc("payment_version", 1), FindAndModifyOptions.options().returnNew(true),
                        PaymentRequest.class)
                .switchIfEmpty(Mono.error(() -> new StaleVersionException(current.requestId(), current.paymentVersion())));
    }
}
