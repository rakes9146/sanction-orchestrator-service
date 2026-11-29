package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.audit.AuditPublisher;
import com.poc.sanction.orchestrator.audit.AuditPublisher.Ctx;
import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.dto.PaymentStatusPayload;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.outbox.EventFactory;
import com.poc.sanction.orchestrator.outbox.OutboxRepository;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * The only place a payment changes state (StateMachine.apply in the skill). One call does, inside the caller's
 * transaction: guarded update + version bump, a state_history row, and a payment.status.v1 event in the outbox.
 * An illegal transition changes nothing and is audited as ILLEGAL_TRANSITION.
 */
@Component
public class PaymentTransitions {

    private static final Logger log = LoggerFactory.getLogger(PaymentTransitions.class);
    private static final Set<PaymentState> HUMAN_VISIBLE =
            Set.of(PaymentState.REVIEW_PENDING_L3, PaymentState.RFI_PENDING);

    /**
     * @param fields extra columns to set in the same update (screening_outcome, disposition, floors, ...), snake_case
     */
    public record Change(PaymentState to, String reasonCode, String causationId, Map<String, Object> fields) {
        public static Change to(PaymentState to, String reasonCode, String causationId) {
            return new Change(to, reasonCode, causationId, new LinkedHashMap<>());
        }

        public Change with(String field, Object value) {
            fields.put(field, value);
            return this;
        }
    }

    private final PaymentRepository payments;
    private final OutboxRepository outbox;
    private final EventFactory events;
    private final AuditPublisher audit;
    private final OrchestratorProperties props;
    private final Clock clock;

    public PaymentTransitions(PaymentRepository payments, OutboxRepository outbox,
                              EventFactory events, AuditPublisher audit, OrchestratorProperties props, Clock clock) {
        this.payments = payments;
        this.outbox = outbox;
        this.events = events;
        this.audit = audit;
        this.props = props;
        this.clock = clock;
    }

    /** Emits the updated payment, or nothing when the transition is not allowed. */
    public Mono<PaymentRequest> apply(PaymentRequest current, Change change) {
        if (!current.state().canMoveTo(change.to())) {
            return rejectIllegal(current, change);
        }
        Update update = new Update().set("state", change.to().name()).set("updated_at", clock.instant())
                .set("reason_code", change.reasonCode());
        change.fields().forEach(update::set);
        return payments.updateGuarded(current, update)
                .flatMap(updated -> auditTransition(current, updated, change)
                        .then(publishStatus(current.state(), updated, change.causationId()))
                        .thenReturn(updated))
                .doOnNext(u -> log.info("state requestId={} paymentId={} {} -> {} version={} reason={}",
                        u.requestId(), u.paymentId(), current.state(), u.state(), u.paymentVersion(),
                        change.reasonCode()));
    }

    private Mono<PaymentRequest> rejectIllegal(PaymentRequest current, Change change) {
        log.warn("illegal transition requestId={} {} -> {}", current.requestId(), current.state(), change.to());
        Ctx ctx = new Ctx(current.requestId(), current.paymentId(), change.causationId(), current.traceparent());
        return audit.record(ctx, "ILLEGAL_TRANSITION", "STATE", "REJECTED",
                        "rejected " + current.state() + " -> " + change.to(),
                        Map.of("from_state", current.state().name(), "to_state", change.to().name()))
                .then(Mono.empty());
    }

    /**
     * The state history lives in the audit service, not in a table of our own: one STATE_TRANSITION audit event per move, written to the
     * outbox in the same transaction as the state change (so it commits or rolls back with it).
     */
    private Mono<Void> auditTransition(PaymentRequest before, PaymentRequest after, Change change) {
        Ctx ctx = new Ctx(after.requestId(), after.paymentId(), change.causationId(), after.traceparent());
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("from_state", before.state().name());
        details.put("to_state", after.state().name());
        details.put("reason_code", change.reasonCode());
        details.put("payment_version", after.paymentVersion());
        return audit.record(ctx, "STATE_TRANSITION", "STATE", "SUCCESS", before.state() + " -> " + after.state(), details);
    }

    /** payment.status.v1 for the first insert (state RECEIVED, no previous state). */
    public Mono<Void> publishInitial(PaymentRequest created, String causationId) {
        return publishStatus(null, created, causationId);
    }

    private Mono<Void> publishStatus(PaymentState previous, PaymentRequest now, String causationId) {
        boolean finalOnly = "FINAL_ONLY".equalsIgnoreCase(props.status().publishMode());
        if (finalOnly && !now.state().isTerminal() && !HUMAN_VISIBLE.contains(now.state())) {
            return Mono.empty();
        }
        PaymentStatusPayload payload = new PaymentStatusPayload(now.txnRef(), now.sourceSystem(), now.state().name(),
                previous == null ? null : previous.name(), now.state().isTerminal(), now.disposition(),
                now.reasonCode(), now.screeningOutcome(), now.reviewTier(), now.aiLevel(), now.paymentVersion(),
                now.caseId(), now.appliedDecisionId(), now.format(), PaymentSummary.amount(now.parsedMessage()),
                PaymentSummary.parties(now.parsedMessage()));
        return outbox.enqueue(events.create(Topics.PAYMENT_STATUS, "PaymentStatusChanged", now.paymentId(),
                now.requestId(), causationId, now.traceparent(), payload, false));
    }
}
