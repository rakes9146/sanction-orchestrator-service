package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.dto.ReviewRequestedPayload.Reason;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * RFI_PENDING returns to REVIEW_PENDING_L3 after {@code routing.rfi-days} business days. There is no RFI-reply topic in
 * the contracts, so the time-out is the only way back in the POC (listed under Open decisions in the README).
 */
@Component
public class RfiScheduler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(RfiScheduler.class);

    private final PaymentRepository payments;
    private final L3Escalation escalation;
    private final TransactionalOperator tx;
    private final Clock clock;
    private final AtomicBoolean running = new AtomicBoolean();
    private Disposable subscription;

    public RfiScheduler(PaymentRepository payments, L3Escalation escalation, TransactionalOperator tx, Clock clock) {
        this.payments = payments;
        this.escalation = escalation;
        this.tx = tx;
        this.clock = clock;
    }

    @Override
    public void start() {
        subscription = Flux.interval(Duration.ofMinutes(1))
                .onBackpressureDrop()
                .concatMap(tick -> returnDueToL3().onErrorResume(e -> {
                    log.error("RFI sweep failed: {}", e.toString());
                    return Mono.empty();
                }))
                .subscribe();
        running.set(true);
    }

    /** One pass; public so tests can run it without waiting a minute. */
    public Mono<Void> returnDueToL3() {
        return payments.findRfiDue(clock.instant())
                .concatMap(p -> escalation.escalate(p, p.caseId(), p.floors(), "RFI_EXPIRED",
                                new Reason("RFI_EXPIRED", "RFI reply window ended without an answer"), null)
                        .as(tx::transactional)
                        .doOnSuccess(v -> log.info("RFI window ended, back to L3 requestId={}", p.requestId())))
                .then();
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
