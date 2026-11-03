package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.audit.AuditPublisher;
import com.poc.sanction.orchestrator.audit.AuditPublisher.Ctx;
import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.dto.ReviewRequestedPayload.Reason;
import com.poc.sanction.orchestrator.messaging.Env;
import com.poc.sanction.orchestrator.messaging.EventHandler;
import com.poc.sanction.orchestrator.messaging.IdempotentRunner;
import com.poc.sanction.orchestrator.messaging.PoisonEventException;
import com.poc.sanction.orchestrator.messaging.RecordMeta;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.outbox.EventFactory;
import com.poc.sanction.orchestrator.outbox.OutboxRepository;
import com.poc.sanction.orchestrator.pipeline.PaymentTransitions.Change;
import com.poc.sanction.orchestrator.pipeline.PreAiChecks.GoodGuyResult;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import com.poc.sanction.orchestrator.repository.StageResultRepository;
import com.poc.sanction.orchestrator.tracking.MessageTracker;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * Consumer 2: screening.result.v1. Stores the result, applies the aggregator checks AG-01..03 and the pre-AI checks
 * PA-01 / PA-03 / PA-04 / PA-05, then releases, escalates to L3, or sends ai.review.request.v1.
 */
@Component
public class ScreeningResultHandler implements EventHandler {

    private static final Logger log = LoggerFactory.getLogger(ScreeningResultHandler.class);

    private final IdempotentRunner idempotent;
    private final PaymentRepository payments;
    private final PaymentTransitions transitions;
    private final L3Escalation escalation;
    private final PreAiChecks preAi;
    private final FloorEvaluator floorEvaluator;
    private final StageResultRepository results;
    private final MessageTracker tracker;
    private final AuditPublisher audit;
    private final EventFactory events;
    private final OutboxRepository outbox;
    private final OrchestratorProperties props;

    public ScreeningResultHandler(IdempotentRunner idempotent, PaymentRepository payments,
                                  PaymentTransitions transitions, L3Escalation escalation, PreAiChecks preAi,
                                  FloorEvaluator floorEvaluator, StageResultRepository results, MessageTracker tracker,
                                  AuditPublisher audit, EventFactory events, OutboxRepository outbox,
                                  OrchestratorProperties props) {
        this.idempotent = idempotent;
        this.payments = payments;
        this.transitions = transitions;
        this.escalation = escalation;
        this.preAi = preAi;
        this.floorEvaluator = floorEvaluator;
        this.results = results;
        this.tracker = tracker;
        this.audit = audit;
        this.events = events;
        this.outbox = outbox;
        this.props = props;
    }

    @Override
    public Mono<Void> handle(JsonNode root, RecordMeta meta) {
        Env env = new Env(root);
        if (!"ScreeningCompleted".equals(env.eventType())) {
            throw new PoisonEventException("unknown event type: " + env.eventType());
        }
        if ("RESCREEN".equals(env.payload().path("request_kind").asString(""))) {
            return Mono.empty();
        }
        String requestId = env.requiredRequestId();
        return idempotent.once(Topics.GROUP_SCREENING_RESULT, env.eventId(), () -> payments.findByRequestId(requestId)
                .switchIfEmpty(Mono.error(() -> new PoisonEventException("unknown request id " + requestId)))
                .flatMap(request -> record(request, env).then(decide(request, env))));
    }

    /** Stores the response and closes the tracking row of the request it answers. */
    private Mono<Void> record(PaymentRequest request, Env env) {
        return tracker.markResponse(env.causationId(), env.eventId())
                .then(results.save(StageResultRepository.SCREENING, request.requestId(), request.paymentId(),
                        env.eventId(), env.payload().toString()));
    }

    private Mono<Void> decide(PaymentRequest request, Env env) {
        Ctx ctx = new Ctx(request.requestId(), request.paymentId(), env.eventId(), env.traceparent());
        if (request.state() != PaymentState.SCREENING) {
            log.warn("late screening result ignored requestId={} state={}", request.requestId(), request.state());
            return audit.record(ctx, "LATE_RESPONSE_IGNORED", "SCREENING", "REJECTED",
                    "screening result arrived in state " + request.state(), Map.of("state", request.state().name()));
        }
        JsonNode p = env.payload();
        List<JsonNode> hits = new ArrayList<>();
        p.path("hits").forEach(hits::add);
        boolean incomplete = p.path("incomplete").asBoolean(false) || !"COMPLETED".equals(p.path("status").asString(""));
        Mono<Void> received = audit.record(ctx, "SCREENING_RESULT_RECEIVED", "SCREENING", "SUCCESS",
                "screening " + p.path("status").asString("?") + ", " + hits.size() + " hits",
                Map.of("status", p.path("status").asString("?"), "incomplete", incomplete, "hits", hits.size(),
                        "duration_ms", p.path("duration_ms").asInt(0),
                        "watchlist_version", p.path("watchlist_version").asString("")));
        if (incomplete) {
            return received.then(incompleteScreening(request, env, ctx));
        }
        if (hits.isEmpty()) {
            return received.then(release(request, env, ctx, "AG-01", "no hits"));
        }
        return received.then(holdForAi(request, env, ctx, hits));
    }

    /** AG-03: never cleared; goes to a human with floor G-07. */
    private Mono<Void> incompleteScreening(PaymentRequest request, Env env, Ctx ctx) {
        return screeningIncomplete(request, env.eventId(), ctx, "SCREENING_INCOMPLETE");
    }

    /** Shared by AG-03 and the screening timeout: SCREENING -> SCREENING_INCOMPLETE -> REVIEW_PENDING_L3. */
    public Mono<Void> screeningIncomplete(PaymentRequest request, String causationId, Ctx ctx, String reason) {
        List<String> floors = new ArrayList<>(floorEvaluator.floorsForTriggers(List.of("SCREENING_INCOMPLETE")));
        Change incomplete = Change.to(PaymentState.SCREENING_INCOMPLETE, reason, causationId)
                .with("screening_outcome", "INCONCLUSIVE").with("floors", floors).with("review_tier", "NONE");
        return audit.record(ctx, "AGGREGATOR_DECIDED", "AGGREGATION", "SUCCESS", "AG-03 screening incomplete -> L3",
                        Map.of("rule", "AG-03", "reason", reason, "floors", floors))
                .then(transitions.apply(request, incomplete))
                .flatMap(inc -> escalation.escalate(inc, null, floors, reason,
                        new Reason(reason, "Screening did not complete; a payment is never cleared on an incomplete screening"),
                        causationId));
    }

    /** AG-01: nothing to review -> RELEASED, no AI call. */
    private Mono<Void> release(PaymentRequest request, Env env, Ctx ctx, String rule, String why) {
        Change change = Change.to(PaymentState.RELEASED, null, env.eventId())
                .with("screening_outcome", "NO_MATCH_IDENTIFIED").with("disposition", "RELEASE")
                .with("review_tier", "NONE");
        return audit.record(ctx, "AGGREGATOR_DECIDED", "AGGREGATION", "SUCCESS", rule + " " + why + " -> RELEASED",
                        Map.of("rule", rule, "why", why))
                .then(transitions.apply(request, change)).then();
    }

    /** AG-02: there are hits. Run PA-01, PA-03, then PA-04 / PA-05 and ask the AI (or go to L3 if the AI is off). */
    private Mono<Void> holdForAi(PaymentRequest request, Env env, Ctx ctx, List<JsonNode> hits) {
        return preAi.goodGuy(request, hits).flatMap(gg -> {
            if (gg.remaining().isEmpty()) {
                return audit.record(ctx, "GOOD_GUY_SUPPRESSED", "PRE_AI", "SUCCESS",
                                "all " + hits.size() + " hits suppressed by good-guy records",
                                Map.of("suppressed", gg.suppressed().stream().map(s -> s.path("good_guy_id").asString()).toList()))
                        .then(release(request, env, ctx, "AG-01", "all hits suppressed by good-guy records"));
            }
            return afterGoodGuy(request, env, ctx, gg);
        });
    }

    private Mono<Void> afterGoodGuy(PaymentRequest request, Env env, Ctx ctx, GoodGuyResult gg) {
        List<String> injection = preAi.injectionPatterns(request);
        Set<String> floors = screeningFloors(env.payload(), gg.remaining());
        Mono<Void> securityAudit = Mono.empty();
        if (!injection.isEmpty()) {
            floors.add("G-05");
            securityAudit = audit.record(ctx, "SECURITY_EVENT", "PRE_AI", "SUCCESS",
                    "prompt-injection text found: " + injection, Map.of("patterns", injection, "floor", "G-05"));
        }
        String outcome = gg.remaining().stream().anyMatch(h -> "HARD".equals(h.path("severity").asString("")))
                ? "LIKELY_MATCH_REQUIRES_REVIEW" : "POTENTIAL_MATCH";
        List<String> floorList = new ArrayList<>(floors);
        Change toAi = Change.to(PaymentState.AI_REVIEW, null, env.eventId())
                .with("screening_outcome", outcome).with("floors", floorList)
                .with("security_event", !injection.isEmpty()).with("ai_level", props.ai().enabled() ? "L1" : null)
                .with("review_tier", "NONE");
        Mono<Void> decided = audit.record(ctx, "AGGREGATOR_DECIDED", "AGGREGATION", "SUCCESS",
                "AG-02 " + gg.remaining().size() + " hits -> AI review",
                Map.of("rule", "AG-02", "hits", gg.remaining().size(), "floors", floorList, "outcome", outcome));
        return securityAudit.then(decided).then(transitions.apply(request, toAi)).flatMap(ai -> {
            if (!props.ai().enabled()) {
                return killSwitch(ai, floorList, env.eventId());
            }
            return preAi.buildAiPackage(ai, gg.remaining(), gg.suppressed(), floorList, injection)
                    .flatMap(pkg -> sendAiRequest(ai, pkg, env));
        });
    }

    private Mono<Void> sendAiRequest(PaymentRequest ai, ObjectNode pkg, Env env) {
        var event = events.create(Topics.AI_REVIEW_REQUEST, "AiReviewRequested", ai.paymentId(), ai.requestId(),
                env.eventId(), ai.traceparent(), pkg, true);
        return outbox.enqueue(event).then(audit.record(
                new Ctx(ai.requestId(), ai.paymentId(), event.eventId(), ai.traceparent()), "AI_REQUESTED", "AI",
                "SUCCESS", "AI review requested", Map.of("event_id", event.eventId(),
                        "timeout_ms", props.timeouts().aiMs())));
    }

    /** Routing rule 2 with the kill switch on: no AI call, floor G-08, straight to L3. */
    private Mono<Void> killSwitch(PaymentRequest ai, List<String> floors, String causationId) {
        Set<String> all = new LinkedHashSet<>(floors);
        all.addAll(floorEvaluator.floorsForTriggers(List.of("AI_KILL_SWITCH")));
        List<String> list = new ArrayList<>(all);
        Ctx ctx = new Ctx(ai.requestId(), ai.paymentId(), causationId, ai.traceparent());
        return audit.record(ctx, "ROUTING_DECIDED", "ROUTING", "SUCCESS", "AI kill switch on -> L3",
                        Map.of("rule", "R2", "floors", list, "route", "L3"))
                .then(escalation.escalate(ai, null, list, "AI_KILL_SWITCH",
                        new Reason("AI_KILL_SWITCH", "AI is switched off; a human decides"), causationId));
    }

    /** Floors from the screening service: rule ids, hit / result floor hints, and G-01 for any HARD hit. */
    Set<String> screeningFloors(JsonNode payload, List<JsonNode> hits) {
        List<String> triggers = new ArrayList<>();
        Set<String> floors = new LinkedHashSet<>();
        for (JsonNode h : hits) {
            triggers.add(h.path("rule_id").asString(""));
            if ("HARD".equals(h.path("severity").asString(""))) {
                floors.add("G-01");
            }
            if (h.path("floor_hint").isString()) {
                floors.add(h.path("floor_hint").asString());
            }
        }
        payload.path("floor_hints").forEach(f -> floors.add(f.asString()));
        floors.addAll(floorEvaluator.floorsForTriggers(triggers));
        return floors;
    }
}
