package com.poc.sanction.orchestrator.outbox;

import com.poc.sanction.orchestrator.audit.AuditPublisher;
import com.poc.sanction.orchestrator.audit.AuditPublisher.Ctx;
import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.pipeline.PaymentTransitions;
import com.poc.sanction.orchestrator.pipeline.PaymentTransitions.Change;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import com.poc.sanction.orchestrator.tracking.MessageTracker;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;
import reactor.kafka.sender.SenderRecord;
import reactor.kafka.sender.SenderResult;
import reactor.util.retry.Retry;

/**
 * Publishes PENDING outbox rows, oldest first. Each row is tried {@code retry.attempts} times with a fixed backoff and
 * the same event_id; the x-attempt header carries the attempt number. After the last failure the row, the tracking
 * row and (for screening / AI requests) the payment are marked failed and SEND_FAILED is audited.
 */
@Component
public class OutboxRelay implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final int BATCH = 50;
    private static final Set<String> REQUEST_TOPICS = Set.of(Topics.SCREENING_REQUEST, Topics.AI_REVIEW_REQUEST);

    private final OutboxRepository outbox;
    private final MessageTracker tracker;
    private final AuditPublisher audit;
    private final PaymentRepository payments;
    private final PaymentTransitions transitions;
    private final TransactionalOperator tx;
    private final OrchestratorProperties props;
    private final KafkaSender<String, String> sender;
    private final AtomicBoolean running = new AtomicBoolean();
    private Disposable subscription;

    public OutboxRelay(OutboxRepository outbox, MessageTracker tracker, AuditPublisher audit,
                       PaymentRepository payments, PaymentTransitions transitions, TransactionalOperator tx,
                       OrchestratorProperties props) {
        this.outbox = outbox;
        this.tracker = tracker;
        this.audit = audit;
        this.payments = payments;
        this.transitions = transitions;
        this.tx = tx;
        this.props = props;
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafka().bootstrapServers());
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        cfg.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        cfg.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        cfg.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000);
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        this.sender = KafkaSender.create(SenderOptions.<String, String>create(cfg));
    }

    @Override
    public void start() {
        // The one place that subscribes to the poll loop; drops a tick if the previous batch is still running.
        subscription = Flux.interval(Duration.ofMillis(props.outboxPollMs()))
                .onBackpressureDrop()
                .concatMap(tick -> publishBatch().onErrorResume(e -> {
                    log.error("outbox batch failed: {}", e.toString());
                    return Mono.empty();
                }))
                .subscribe();
        running.set(true);
    }

    /** One poll: send every PENDING row in order. Public so tests can drive it without waiting for the timer. */
    public Mono<Void> publishBatch() {
        return outbox.findPending(BATCH).concatMap(this::publishOne).then();
    }

    private Mono<Void> publishOne(Document row) {
        OutboundEvent event = new OutboundEvent(row.getString("event_id"), row.getString("event_type"),
                row.getString("topic"), row.getString("key"), row.getString("payment_id"),
                row.getString("request_id"), row.getString("traceparent"), row.getString("event_json"),
                row.getBoolean("expects_response", false));
        AtomicInteger attempt = new AtomicInteger();
        return Mono.defer(() -> {
                    int a = attempt.incrementAndGet();
                    return tracker.recordSending(event, a).then(send(event, a));
                })
                .retryWhen(Retry.fixedDelay(Math.max(props.retry().attempts() - 1, 0),
                                Duration.ofMillis(props.retry().backoffMs()))
                        .doBeforeRetryAsync(s -> onRetry(event, attempt.get(), s.failure()))
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
                .flatMap(result -> outbox.markPublished(row.getString("_id"), result.recordMetadata().partition(),
                                result.recordMetadata().offset(), attempt.get())
                        .then(tracker.markAcked(event.eventId(), result.recordMetadata().partition(),
                                result.recordMetadata().offset()))
                        .doOnSuccess(v -> log.info("published requestId={} paymentId={} topic={} eventId={} partition={} offset={} attempt={}",
                                event.requestId(), event.paymentId(), event.topic(), event.eventId(),
                                result.recordMetadata().partition(), result.recordMetadata().offset(), attempt.get())))
                .onErrorResume(e -> onFailed(row, event, attempt.get(), e));
    }

    private Mono<SenderResult<String>> send(OutboundEvent e, int attempt) {
        ProducerRecord<String, String> record = new ProducerRecord<>(e.topic(), e.key(), e.json());
        header(record, "event_type", e.eventType());
        header(record, "schema_version", "1.0.0");
        header(record, "content-type", "application/json");
        header(record, "x-request-id", e.requestId());
        header(record, "x-payment-id", e.paymentId());
        header(record, "traceparent", e.traceparent());
        header(record, "x-attempt", Integer.toString(attempt));
        header(record, "x-synthetic", "true");
        return sender.send(Mono.just(SenderRecord.create(record, e.eventId()))).next()
                .flatMap(r -> r.exception() == null ? Mono.just(r) : Mono.error(r.exception()));
    }

    private static void header(ProducerRecord<String, String> r, String name, String value) {
        if (value != null) {
            r.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
        }
    }

    private Mono<Void> onRetry(OutboundEvent e, int failedAttempt, Throwable cause) {
        log.warn("send retry requestId={} topic={} eventId={} failedAttempt={} cause={}", e.requestId(), e.topic(),
                e.eventId(), failedAttempt, cause.toString());
        if (Topics.AUDIT_EVENTS.equals(e.topic())) {
            return Mono.empty();
        }
        // best effort: never let an audit problem block the send
        return audit.record(new Ctx(e.requestId(), e.paymentId(), e.eventId(), e.traceparent()), "SEND_RETRY", "KAFKA",
                "FAILURE", "attempt " + failedAttempt + " to " + e.topic() + " failed",
                Map.of("topic", e.topic(), "attempt", failedAttempt)).onErrorResume(x -> Mono.empty());
    }

    private Mono<Void> onFailed(Document row, OutboundEvent e, int attempts, Throwable cause) {
        log.error("send FAILED requestId={} topic={} eventId={} attempts={} cause={}", e.requestId(), e.topic(),
                e.eventId(), attempts, cause.toString());
        Mono<Void> bookkeeping = outbox.markFailed(row.getString("_id"), cause.toString(), attempts)
                .then(tracker.markFailed(e.eventId()));
        if (Topics.AUDIT_EVENTS.equals(e.topic())) {
            return bookkeeping;
        }
        Mono<Void> auditFailure = audit.record(new Ctx(e.requestId(), e.paymentId(), e.eventId(), e.traceparent()),
                "SEND_FAILED", "KAFKA", "FAILURE", "send to " + e.topic() + " failed after " + attempts + " attempts",
                Map.of("topic", e.topic(), "attempts", attempts));
        return bookkeeping.then(auditFailure).then(REQUEST_TOPICS.contains(e.topic()) ? failPayment(e) : Mono.empty())
                .onErrorResume(x -> {
                    log.error("failure bookkeeping failed: {}", x.toString());
                    return Mono.empty();
                });
    }

    /** A screening / AI request that never left: the payment cannot progress, so it becomes PROCESSING_ERROR. */
    private Mono<Void> failPayment(OutboundEvent e) {
        return payments.findByRequestId(e.requestId())
                .filter(p -> p.state() == PaymentState.SCREENING || p.state() == PaymentState.AI_REVIEW)
                .flatMap(p -> transitions.apply(p, Change.to(PaymentState.PROCESSING_ERROR, "SEND_FAILED",
                        e.eventId()).with("review_tier", "NONE")))
                .as(tx::transactional)
                .then();
    }

    @Override
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
        sender.close();
        running.set(false);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
