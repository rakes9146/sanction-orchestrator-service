package com.poc.sanction.orchestrator.tracking;

import com.poc.sanction.orchestrator.audit.AuditPublisher;
import com.poc.sanction.orchestrator.audit.AuditPublisher.Ctx;
import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.outbox.OutboundEvent;
import com.poc.sanction.orchestrator.outbox.OutboxRepository;
import com.poc.sanction.orchestrator.pipeline.AiResultHandler;
import com.poc.sanction.orchestrator.pipeline.ScreeningResultHandler;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Every second: requests that the broker acked but nobody answered within the timeout. Waiting forever is a failure,
 * not a silent hang. Per stage, one re-send with the SAME event_id is allowed (downstream idempotency prevents double
 * work); after that the request is TIMED_OUT and the payment follows AG-03 (screening) or routing rule 2 (AI).
 */
@Component
public class ResponseTimeoutWatchdog implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ResponseTimeoutWatchdog.class);

    private final MessageTracker tracker;
    private final OutboxRepository outbox;
    private final PaymentRepository payments;
    private final ScreeningResultHandler screening;
    private final AiResultHandler ai;
    private final AuditPublisher audit;
    private final TransactionalOperator tx;
    private final OrchestratorProperties props;
    private final AtomicBoolean running = new AtomicBoolean();
    private Disposable subscription;

    public ResponseTimeoutWatchdog(MessageTracker tracker, OutboxRepository outbox, PaymentRepository payments,
                                   ScreeningResultHandler screening, AiResultHandler ai, AuditPublisher audit,
                                   TransactionalOperator tx, OrchestratorProperties props) {
        this.tracker = tracker;
        this.outbox = outbox;
        this.payments = payments;
        this.screening = screening;
        this.ai = ai;
        this.audit = audit;
        this.tx = tx;
        this.props = props;
    }

    @Override
    public void start() {
        subscription = Flux.interval(Duration.ofSeconds(1))
                .onBackpressureDrop()
                .concatMap(tick -> sweep().onErrorResume(e -> {
                    log.error("watchdog sweep failed: {}", e.toString());
                    return Mono.empty();
                }))
                .subscribe();
        running.set(true);
    }

    /** One pass over both request topics. Public so tests can run it without waiting for the timer. */
    public Mono<Void> sweep() {
        return Flux.concat(
                        tracker.findOverdue(Topics.SCREENING_REQUEST, props.timeouts().screeningMs()),
                        tracker.findOverdue(Topics.AI_REVIEW_REQUEST, props.timeouts().aiMs()))
                .concatMap(row -> handleOverdue(row).as(tx::transactional).onErrorResume(e -> {
                    log.error("timeout handling failed eventId={}: {}", row.getString("event_id"), e.toString());
                    return Mono.empty();
                }))
                .then();
    }

    private Mono<Void> handleOverdue(Document row) {
        String eventId = row.getString("event_id");
        String topic = row.getString("topic");
        return payments.findByRequestId(row.getString("request_id"))
                .flatMap(request -> {
                    PaymentState waiting = Topics.SCREENING_REQUEST.equals(topic)
                            ? PaymentState.SCREENING : PaymentState.AI_REVIEW;
                    if (request.state() != waiting) {
                        return tracker.markTimedOut(eventId).then();
                    }
                    Mono<Boolean> resend = props.timeouts().resendOnce() ? tracker.markResent(eventId)
                            : Mono.just(false);
                    return resend.flatMap(resent -> resent ? resend(request, row)
                            : tracker.markTimedOut(eventId).flatMap(won -> won ? timedOut(request, row) : Mono.empty()));
                });
    }

    /** Same event_id, same stored JSON: a second outbox row for the same event. */
    private Mono<Void> resend(PaymentRequest request, Document row) {
        String eventId = row.getString("event_id");
        return outbox.findByEventId(eventId).next().flatMap(original -> {
            OutboundEvent copy = new OutboundEvent(eventId, original.getString("event_type"), original.getString("topic"),
                    original.getString("key"), original.getString("payment_id"), original.getString("request_id"),
                    original.getString("traceparent"), original.getString("event_json"), true);
            log.warn("no response, re-sending requestId={} topic={} eventId={}", request.requestId(),
                    copy.topic(), eventId);
            return audit.record(ctx(request, eventId), "SEND_RETRY", "KAFKA", "FAILURE",
                            "no response on " + copy.topic() + "; re-sent once", Map.of("topic", copy.topic(), "resend", true))
                    .then(outbox.enqueue(copy));
        });
    }

    private Mono<Void> timedOut(PaymentRequest request, Document row) {
        String eventId = row.getString("event_id");
        String topic = row.getString("topic");
        log.error("response TIMEOUT requestId={} topic={} eventId={}", request.requestId(), topic, eventId);
        Mono<Void> audited = audit.record(ctx(request, eventId), "RESPONSE_TIMEOUT", "KAFKA", "FAILURE",
                "no response on " + topic, Map.of("topic", topic, "event_id", eventId));
        Mono<Void> follow = Topics.SCREENING_REQUEST.equals(topic)
                ? screening.screeningIncomplete(request, eventId, ctx(request, eventId), "RESPONSE_TIMEOUT")
                : ai.aiUnavailable(request, "AI_TIMEOUT", eventId);
        return audited.then(follow);
    }

    private static Ctx ctx(PaymentRequest r, String eventId) {
        return new Ctx(r.requestId(), r.paymentId(), eventId, r.traceparent());
    }

    @Override
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
        running.set(false);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
