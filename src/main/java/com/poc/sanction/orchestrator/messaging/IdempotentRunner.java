package com.poc.sanction.orchestrator.messaging;

import com.poc.sanction.orchestrator.repository.ProcessedEventRepository;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

/**
 * Runs a consumer's work exactly once per event: the processed_events insert and the work share one Mongo
 * transaction. A duplicate key (already processed, or the same payment arriving twice) rolls the work back and is
 * treated as "already done", so the offset is still committed by the caller.
 */
@Component
public class IdempotentRunner {

    private static final Logger log = LoggerFactory.getLogger(IdempotentRunner.class);

    private final ProcessedEventRepository processed;
    private final TransactionalOperator tx;

    public IdempotentRunner(ProcessedEventRepository processed, TransactionalOperator tx) {
        this.processed = processed;
        this.tx = tx;
    }

    public Mono<Void> once(String consumer, String eventId, Supplier<Mono<Void>> work) {
        return Mono.defer(() -> processed.markProcessed(consumer, eventId).then(Mono.defer(work)))
                .as(tx::transactional)
                .onErrorResume(DuplicateKeyException.class, e -> {
                    log.info("duplicate skipped consumer={} eventId={}", consumer, eventId);
                    return Mono.empty();
                });
    }
}
