package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.audit.AuditPublisher;
import com.poc.sanction.orchestrator.audit.AuditPublisher.Ctx;
import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.dto.ReviewStatusPayload;
import com.poc.sanction.orchestrator.messaging.Env;
import com.poc.sanction.orchestrator.messaging.EventHandler;
import com.poc.sanction.orchestrator.messaging.IdempotentRunner;
import com.poc.sanction.orchestrator.messaging.PoisonEventException;
import com.poc.sanction.orchestrator.messaging.RecordMeta;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.outbox.EventFactory;
import com.poc.sanction.orchestrator.outbox.OutboxRepository;
import com.poc.sanction.orchestrator.pipeline.PaymentTransitions.Change;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import com.poc.sanction.orchestrator.repository.ReviewLinkRepository;
import com.poc.sanction.orchestrator.tracking.MessageTracker;
import com.poc.sanction.orchestrator.util.BusinessDays;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

/**
 * Consumer 4: review.decision.command.v1. Validates the officer's decision (case, role, duplicate key, state, payment
 * version), applies it, and always answers on review.status.v1 with APPLIED or NOT_APPLIED plus a reason.
 */
@Component
public class ReviewDecisionHandler implements EventHandler {

    private static final Logger log = LoggerFactory.getLogger(ReviewDecisionHandler.class);

    private final IdempotentRunner idempotent;
    private final PaymentRepository payments;
    private final PaymentTransitions transitions;
    private final ReviewLinkRepository links;
    private final MessageTracker tracker;
    private final AuditPublisher audit;
    private final EventFactory events;
    private final OutboxRepository outbox;
    private final OrchestratorProperties props;
    private final Clock clock;

    public ReviewDecisionHandler(IdempotentRunner idempotent, PaymentRepository payments,
                                 PaymentTransitions transitions, ReviewLinkRepository links, MessageTracker tracker,
                                 AuditPublisher audit, EventFactory events, OutboxRepository outbox,
                                 OrchestratorProperties props, Clock clock) {
        this.idempotent = idempotent;
        this.payments = payments;
        this.transitions = transitions;
        this.links = links;
        this.tracker = tracker;
        this.audit = audit;
        this.events = events;
        this.outbox = outbox;
        this.props = props;
        this.clock = clock;
    }

    @Override
    public Mono<Void> handle(JsonNode root, RecordMeta meta) {
        Env env = new Env(root);
        if (!"ReviewDecisionSubmitted".equals(env.eventType())) {
            throw new PoisonEventException("unknown event type: " + env.eventType());
        }
        for (String f : List.of("decision_id", "case_id", "decision", "idempotency_key")) {
            if (!env.payload().path(f).isString()) {
                throw new PoisonEventException("missing payload field: " + f);
            }
        }
        String requestId = env.requiredRequestId();
        return idempotent.once(Topics.GROUP_REVIEW_DECISION, env.eventId(), () -> payments.findByRequestId(requestId)
                .switchIfEmpty(Mono.error(() -> new PoisonEventException("unknown request id " + requestId)))
                .flatMap(request -> links.findByCaseId(env.payload().path("case_id").asString())
                        .map(java.util.Optional::of).defaultIfEmpty(java.util.Optional.empty())
                        .flatMap(link -> decide(request, link.orElse(null), env))));
    }

    private Mono<Void> decide(PaymentRequest request, Document link, Env env) {
        JsonNode p = env.payload();
        String caseId = p.path("case_id").asString();
        String key = p.path("idempotency_key").asString();
        String decision = p.path("decision").asString();
        PaymentState target = target(decision);

        String reason = null;
        if (link == null || !request.requestId().equals(link.getString("request_id"))) {
            reason = "UNKNOWN_CASE";
        } else if (!"L3_OFFICER".equals(p.path("reviewer").path("role").asString(""))) {
            reason = "ROLE_NOT_ALLOWED";
        } else if (link.getList("applied_keys", String.class, List.of()).contains(key)) {
            reason = "DUPLICATE";
        } else if (request.state() != PaymentState.REVIEW_PENDING_L3 && request.state() != PaymentState.RFI_PENDING) {
            reason = "WRONG_STATE";
        } else if (p.path("expected_payment_version").asLong(-1) != request.paymentVersion()) {
            reason = "STALE_VERSION";
        } else if (target == null) {
            reason = "INVALID_DECISION";
        } else if (!request.state().canMoveTo(target)) {
            reason = "WRONG_STATE";
        }
        if (reason != null) {
            return notApplied(request, env, reason);
        }
        return applied(request, env, decision, target);
    }

    private static PaymentState target(String decision) {
        return switch (decision) {
            case "RELEASE" -> PaymentState.RELEASED;
            case "REJECT" -> PaymentState.REJECTED;
            case "BLOCK" -> PaymentState.BLOCKED;
            case "REQUEST_INFO" -> PaymentState.RFI_PENDING;
            default -> null;
        };
    }

    private Mono<Void> applied(PaymentRequest request, Env env, String decision, PaymentState target) {
        JsonNode p = env.payload();
        String decisionId = p.path("decision_id").asString();
        Change change = switch (target) {
            case RELEASED -> Change.to(target, null, env.eventId()).with("disposition", "RELEASE");
            case REJECTED -> Change.to(target, "RR04", env.eventId()).with("disposition", "REJECT")
                    .with("screening_outcome", "CONFIRMED_MATCH_AFTER_AUTHORIZED_REVIEW");
            case BLOCKED -> Change.to(target, "SANCTIONS_BLOCK", env.eventId()).with("disposition", "BLOCK")
                    .with("screening_outcome", "CONFIRMED_MATCH_AFTER_AUTHORIZED_REVIEW");
            default -> Change.to(target, "RFI_RAISED", env.eventId()).with("disposition", "RFI")
                    .with("rfi_due_at", BusinessDays.add(clock.instant(), props.routing().rfiDays()));
        };
        change.with("applied_decision_id", decisionId).with("review_tier", "OFFICER");
        String reviewer = p.path("reviewer").path("user_id").asString("unknown");
        Ctx ctx = new Ctx(request.requestId(), request.paymentId(), env.eventId(), env.traceparent());
        return transitions.apply(request, change)
                .flatMap(updated -> links.recordApplied(p.path("case_id").asString(),
                                p.path("idempotency_key").asString(), decisionId, decision)
                        .then(audit.record(ctx, "DECISION_APPLIED", "REVIEW", "SUCCESS", "USER", reviewer,
                                decision + " applied by " + reviewer,
                                Map.of("case_id", p.path("case_id").asString(), "decision_id", decisionId,
                                        "decision", decision, "to_state", updated.state().name())))
                        .then(publishStatus(updated, env, "APPLIED", null)))
                .doOnSuccess(v -> log.info("decision applied requestId={} decision={} state={}", request.requestId(),
                        decision, target));
    }

    private Mono<Void> notApplied(PaymentRequest request, Env env, String reason) {
        JsonNode p = env.payload();
        log.warn("decision NOT applied requestId={} caseId={} reason={}", request.requestId(),
                p.path("case_id").asString(), reason);
        Ctx ctx = new Ctx(request.requestId(), request.paymentId(), env.eventId(), env.traceparent());
        return audit.record(ctx, "DECISION_NOT_APPLIED", "REVIEW", "REJECTED", "USER",
                        p.path("reviewer").path("user_id").asString("unknown"), "decision not applied: " + reason,
                        Map.of("case_id", p.path("case_id").asString(), "decision_id", p.path("decision_id").asString(),
                                "reason", reason, "state", request.state().name()))
                .then(publishStatus(request, env, "NOT_APPLIED", reason));
    }

    private Mono<Void> publishStatus(PaymentRequest now, Env env, String result, String reason) {
        JsonNode p = env.payload();
        ReviewStatusPayload payload = new ReviewStatusPayload(p.path("decision_id").asString(),
                p.path("case_id").asString(), result, reason, now.state().name(), now.paymentVersion());
        return outbox.enqueue(events.create(Topics.REVIEW_STATUS, "ReviewDecisionProcessed", now.paymentId(),
                now.requestId(), env.eventId(), now.traceparent(), payload, false));
    }
}
