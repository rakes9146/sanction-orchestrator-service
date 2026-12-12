package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.audit.AuditPublisher;
import com.poc.sanction.orchestrator.audit.AuditPublisher.Ctx;
import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.dto.ReviewRequestedPayload.Reason;
import com.poc.sanction.orchestrator.messaging.Env;
import com.poc.sanction.orchestrator.messaging.EventHandler;
import com.poc.sanction.orchestrator.messaging.IdempotentRunner;
import com.poc.sanction.orchestrator.messaging.PoisonEventException;
import com.poc.sanction.orchestrator.messaging.RecordMeta;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.pipeline.PaymentTransitions.Change;
import com.poc.sanction.orchestrator.pipeline.RoutingDecider.Decision;
import com.poc.sanction.orchestrator.pipeline.RoutingDecider.Input;
import com.poc.sanction.orchestrator.pipeline.RoutingDecider.Route;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import com.poc.sanction.orchestrator.repository.StageResultRepository;
import com.poc.sanction.orchestrator.tracking.MessageTracker;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

/**
 * Consumer 3: ai.review.result.v1. Stores the result and applies the routing rules (service skill section 8): release,
 * or escalate to the L3 officer. Also the entry point for "the AI never answered" (timeout / send failure).
 */
@Component
public class AiResultHandler implements EventHandler {

    private static final Logger log = LoggerFactory.getLogger(AiResultHandler.class);

    private final IdempotentRunner idempotent;
    private final PaymentRepository payments;
    private final PaymentTransitions transitions;
    private final L3Escalation escalation;
    private final RoutingDecider decider;
    private final StageResultRepository results;
    private final MessageTracker tracker;
    private final AuditPublisher audit;

    public AiResultHandler(IdempotentRunner idempotent, PaymentRepository payments, PaymentTransitions transitions,
                           L3Escalation escalation, RoutingDecider decider, StageResultRepository results,
                           MessageTracker tracker, AuditPublisher audit) {
        this.idempotent = idempotent;
        this.payments = payments;
        this.transitions = transitions;
        this.escalation = escalation;
        this.decider = decider;
        this.results = results;
        this.tracker = tracker;
        this.audit = audit;
    }

    @Override
    public Mono<Void> handle(JsonNode root, RecordMeta meta) {
        Env env = new Env(root);
        if (!"AiReviewCompleted".equals(env.eventType())) {
            throw new PoisonEventException("unknown event type: " + env.eventType());
        }
        String requestId = env.requiredRequestId();
        return idempotent.once(Topics.GROUP_AI_RESULT, env.eventId(), () -> payments.findByRequestId(requestId)
                .switchIfEmpty(Mono.error(() -> new PoisonEventException("unknown request id " + requestId)))
                .flatMap(request -> record(request, env).then(route(request, env))));
    }

    private Mono<Void> record(PaymentRequest request, Env env) {
        return tracker.markResponse(env.causationId(), env.eventId())
                .then(results.save(StageResultRepository.AI, request.requestId(), request.paymentId(), env.eventId(),
                        env.payload().toString()));
    }

    private Mono<Void> route(PaymentRequest request, Env env) {
        Ctx ctx = new Ctx(request.requestId(), request.paymentId(), env.eventId(), env.traceparent());
        if (request.state() != PaymentState.AI_REVIEW) {
            log.warn("late AI result ignored requestId={} state={}", request.requestId(), request.state());
            return audit.record(ctx, "LATE_RESPONSE_IGNORED", "AI", "REJECTED",
                    "AI result arrived in state " + request.state(), Map.of("state", request.state().name()));
        }
        JsonNode p = env.payload();
        Set<String> aiFloors = new LinkedHashSet<>();
        p.path("floors_applied").forEach(f -> aiFloors.add(f.asString()));
        Input input = new Input(null, p.path("status").asString(""), p.path("proposed_route").asString(""),
                new LinkedHashSet<>(request.floors()), aiFloors,
                request.securityEvent() || p.path("security_event").asBoolean(false),
                p.path("l2").path("gate").path("clear_allowed").asBoolean(false), p.path("qa_sample").asBoolean(false),
                p.path("ai_level_reached").asString(null));
        Decision decision = decider.decide(input);
        Mono<Void> received = audit.record(ctx, "AI_RESULT_RECEIVED", "AI", "SUCCESS",
                "AI " + p.path("status").asString("?") + ", route " + p.path("proposed_route").asString("?"),
                Map.of("status", p.path("status").asString("?"), "level", p.path("ai_level_reached").asString(""),
                        "proposed_route", p.path("proposed_route").asString(""),
                        "alert_score", p.path("alert_score").asDouble(0)));
        return received.then(apply(request, decision, input, env.eventId(), ctx,
                p.path("ai_level_reached").asString(null), p.path("alert_score").asDouble(0)));
    }

    /**
     * AI never answered (response timeout, or the request could not be sent): routing rule 2 with floor G-07.
     * Called by the timeout watchdog.
     */
    public Mono<Void> aiUnavailable(PaymentRequest request, String trigger, String causationId) {
        if (request.state() != PaymentState.AI_REVIEW) {
            return Mono.empty();
        }
        Ctx ctx = new Ctx(request.requestId(), request.paymentId(), causationId, request.traceparent());
        Input input = new Input(trigger, null, null, new LinkedHashSet<>(request.floors()), Set.of(),
                request.securityEvent(), false, false, null);
        return apply(request, decider.decide(input), input, causationId, ctx, null, 0);
    }

    private Mono<Void> apply(PaymentRequest request, Decision decision, Input input, String causationId, Ctx ctx,
                             String aiLevel, double score) {
        List<String> floors = new ArrayList<>(decision.floors());
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("rule", decision.rule());
        details.put("route", decision.route().name());
        details.put("floors", floors);
        details.put("alert_score", score);
        details.put("reason", decision.reason());
        details.put("from_state", request.state().name());
        details.put("to_state", decision.route() == Route.RELEASE ? "RELEASED" : "REVIEW_PENDING_L3");
        Mono<Void> decided = audit.record(ctx, "ROUTING_DECIDED", "ROUTING", "SUCCESS",
                decision.reason() + " -> " + details.get("to_state"), details);
        if (decision.route() == Route.RELEASE) {
            Change release = Change.to(PaymentState.RELEASED, null, causationId)
                    .with("screening_outcome", "NO_MATCH_IDENTIFIED").with("disposition", "RELEASE")
                    .with("review_tier", "NONE").with("floors", floors).with("ai_level", aiLevel);
            return decided.then(transitions.apply(request, release))
                    .flatMap(released -> decision.qaCase()
                            ? escalation.queueQaCase(released, floors, causationId) : Mono.empty());
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("ai_level", aiLevel);
        fields.put("security_event", input.securityEvent());
        return decided.then(escalation.escalate(request, null, floors, reasonCode(input, decision),
                new Reason(decision.rule(), decision.reason()), causationId, fields));
    }

    private static String reasonCode(Input input, Decision decision) {
        if (input.failureTrigger() != null) {
            return input.failureTrigger();
        }
        return "R2".equals(decision.rule()) ? "AI_UNAVAILABLE" : "AI_ROUTED_L3";
    }
}
