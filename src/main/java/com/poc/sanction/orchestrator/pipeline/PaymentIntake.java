package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.audit.AuditPublisher;
import com.poc.sanction.orchestrator.audit.AuditPublisher.Ctx;
import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.dto.ScreeningRequestPayload;
import com.poc.sanction.orchestrator.messaging.Env;
import com.poc.sanction.orchestrator.messaging.EventHandler;
import com.poc.sanction.orchestrator.messaging.IdempotentRunner;
import com.poc.sanction.orchestrator.messaging.PoisonEventException;
import com.poc.sanction.orchestrator.messaging.RecordMeta;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.outbox.EventFactory;
import com.poc.sanction.orchestrator.outbox.OutboxRepository;
import com.poc.sanction.orchestrator.parser.InboundPayment;
import com.poc.sanction.orchestrator.parser.ParseFailure;
import com.poc.sanction.orchestrator.parser.ParserRegistry;
import com.poc.sanction.orchestrator.pipeline.PaymentTransitions.Change;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import com.poc.sanction.orchestrator.tracking.MessageTracker;
import com.poc.sanction.orchestrator.util.Ids;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Consumer 1: payments.inbound.v1 -> request document -> audit -> screening.request.v1 (service skill section 1,
 * steps 1-5). Everything below runs in ONE transaction together with the processed_events guard.
 */
@Component
public class PaymentIntake implements EventHandler {

    /** Fields of the mock's own answer key; they must never be used and never be stored. */
    private static final List<String> ANSWER_KEY_FIELDS =
            List.of("expected", "scenario", "scenario_id", "category", "test_case");

    private static final Logger log = LoggerFactory.getLogger(PaymentIntake.class);

    private final IdempotentRunner idempotent;
    private final PaymentRepository payments;
    private final PaymentTransitions transitions;
    private final ParserRegistry parsers;
    private final AuditPublisher audit;
    private final EventFactory events;
    private final OutboxRepository outbox;
    private final MessageTracker tracker;
    private final OrchestratorProperties props;
    private final ObjectMapper mapper;
    private final Clock clock;

    public PaymentIntake(IdempotentRunner idempotent, PaymentRepository payments, PaymentTransitions transitions,
                         ParserRegistry parsers, AuditPublisher audit, EventFactory events, OutboxRepository outbox,
                         MessageTracker tracker, OrchestratorProperties props, ObjectMapper mapper, Clock clock) {
        this.idempotent = idempotent;
        this.payments = payments;
        this.transitions = transitions;
        this.parsers = parsers;
        this.audit = audit;
        this.events = events;
        this.outbox = outbox;
        this.tracker = tracker;
        this.props = props;
        this.mapper = mapper;
        this.clock = clock;
    }

    @Override
    public Mono<Void> handle(JsonNode root, RecordMeta meta) {
        Env env = new Env(root);
        if (!"PaymentSubmitted".equals(env.eventType())) {
            throw new PoisonEventException("unknown event type: " + env.eventType());
        }
        for (String field : List.of("source_system", "txn_ref", "format", "content_type")) {
            if (!env.payload().path(field).isString()) {
                throw new PoisonEventException("missing payload field: " + field);
            }
        }
        if (env.payload().path("raw_message").isMissingNode() || env.payload().path("raw_message").isNull()) {
            throw new PoisonEventException("missing payload field: raw_message");
        }
        // {source_system, txn_ref} is unique, so a re-sent payment (new event_id) fails the insert and is skipped too
        return idempotent.once(Topics.GROUP_INBOUND, env.eventId(), () -> intake(env, meta));
    }

    private Mono<Void> intake(Env env, RecordMeta meta) {
        JsonNode p = env.payload();
        String requestId = "req_" + Ids.ulid(clock.instant());
        log.info("request created requestId={} paymentId={} txnRef={} format={} topic={} partition={} offset={}",
                requestId, env.paymentId(), p.path("txn_ref").asString(), p.path("format").asString(),
                meta.topic(), meta.partition(), meta.offset());

        List<String> answerKey = ANSWER_KEY_FIELDS.stream().filter(f -> !p.path(f).isMissingNode()).toList();
        ObjectNode storedEvent = (ObjectNode) env.root().deepCopy();
        answerKey.forEach(f -> ((ObjectNode) storedEvent.path("payload")).remove(f));

        PaymentRequest created = PaymentRequest.received(requestId, env.paymentId(), p.path("source_system").asString(),
                p.path("txn_ref").asString(), p.path("format").asString(), env.traceparent(),
                originalMessage(p), toMap(storedEvent), clock.instant());
        Ctx ctx = new Ctx(requestId, env.paymentId(), env.eventId(), env.traceparent());

        return payments.insert(created)
                .flatMap(saved -> warnAnswerKey(ctx, answerKey).thenReturn(saved))
                .flatMap(saved -> audit.record(ctx, "PAYMENT_RECEIVED", "INTAKE", "SUCCESS",
                                "payment received " + p.path("txn_ref").asString(),
                                Map.of("source_system", saved.sourceSystem(), "txn_ref", saved.txnRef(),
                                        "format", saved.format(), "content_type", p.path("content_type").asString()))
                        .then(transitions.publishInitial(saved, env.eventId()))
                        .thenReturn(saved))
                .flatMap(saved -> parseAndRoute(saved, env, inbound(p), ctx));
    }

    /** Parses; on success moves to SCREENING and sends the request, on ParseFailure moves to VALIDATION_FAILED. */
    private Mono<Void> parseAndRoute(PaymentRequest saved, Env env, InboundPayment inbound, Ctx ctx) {
        return parsers.parse(inbound)
                .flatMap(canonical -> startScreening(saved, canonical, env, ctx))
                .onErrorResume(ParseFailure.class, failure -> rejectInvalid(saved, failure, env, ctx));
    }

    private Mono<Void> startScreening(PaymentRequest saved, CanonicalPayment canonical, Env env, Ctx ctx) {
        Change change = Change.to(PaymentState.SCREENING, null, env.eventId())
                .with("parsed_message", mapper.convertValue(canonical, Map.class));
        ScreeningRequestPayload payload = new ScreeningRequestPayload("INITIAL", Topics.SCREENING_RESULT,
                saved.sourceSystem(), saved.txnRef(), saved.format(), props.screening().windowMs(), canonical);
        return audit.record(ctx, "PAYMENT_PARSED", "PARSING", "SUCCESS", "parsed " + saved.format() + " message",
                        Map.of("format", saved.format(), "parties", canonical.parties().size(),
                                "absent_roles", canonical.absentRoles(), "fields", canonical.screenableFields().size()))
                .then(transitions.apply(saved, change))
                .flatMap(screening -> {
                    var request = events.create(Topics.SCREENING_REQUEST, "ScreeningRequested", saved.paymentId(),
                            saved.requestId(), env.eventId(), env.traceparent(), payload, true);
                    return outbox.enqueue(request)
                            .then(audit.record(new Ctx(saved.requestId(), saved.paymentId(), request.eventId(),
                                    env.traceparent()), "SCREENING_REQUESTED", "SCREENING", "SUCCESS",
                                    "screening requested", Map.of("event_id", request.eventId(), "timeout_ms",
                                            props.screening().windowMs())));
                });
    }

    private Mono<Void> rejectInvalid(PaymentRequest saved, ParseFailure failure, Env env, Ctx ctx) {
        log.warn("validation failed requestId={} reason={} detail={}", saved.requestId(), failure.reasonCode(),
                failure.getMessage());
        Change change = Change.to(PaymentState.VALIDATION_FAILED, failure.reasonCode(), env.eventId())
                .with("review_tier", "NONE");
        return audit.record(ctx, "VALIDATION_FAILED", "PARSING", "REJECTED", "validation failed: "
                        + failure.reasonCode(), Map.of("reason_code", failure.reasonCode(),
                        "detail", String.valueOf(failure.getMessage())))
                .then(transitions.apply(saved, change)).then();
    }

    private Mono<Void> warnAnswerKey(Ctx ctx, List<String> found) {
        if (found.isEmpty()) {
            return Mono.empty();
        }
        log.warn("answer-key fields ignored requestId={} fields={}", ctx.requestId(), found);
        return audit.record(ctx, "ANSWER_KEY_FIELD_IGNORED", "INTAKE", "SUCCESS",
                "ignored mock answer-key fields: " + found, Map.of("fields", found));
    }

    private InboundPayment inbound(JsonNode p) {
        return new InboundPayment(p.path("source_system").asString(), p.path("txn_ref").asString(),
                p.path("format").asString(), p.path("format_version").asString(null), p.path("channel").asString(null),
                p.path("direction").asString(null), p.path("amount").path("value").asString(null),
                p.path("amount").path("currency").asString(null), p.path("content_type").asString(),
                p.path("raw_message"));
    }

    private Map<String, Object> originalMessage(JsonNode p) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("content_type", p.path("content_type").asString());
        m.put("raw", mapper.convertValue(p.path("raw_message"), Object.class));
        return m;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> toMap(JsonNode node) {
        return mapper.convertValue(node, Map.class);
    }
}
