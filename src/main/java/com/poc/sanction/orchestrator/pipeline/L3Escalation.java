package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.dto.ReviewRequestedPayload.Reason;
import com.poc.sanction.orchestrator.pipeline.PaymentTransitions.Change;
import com.poc.sanction.orchestrator.repository.StageResultRepository;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.NullNode;

/**
 * Sends a payment to the human officer: moves it to REVIEW_PENDING_L3 and queues review.requested.v1 with the stored
 * screening and AI results attached. Used by AG-03, the AI kill switch, every L3 routing rule, timeouts and the RFI
 * return, so there is exactly one way into L3.
 */
@Component
public class L3Escalation {

    private final PaymentTransitions transitions;
    private final ReviewCaseCreator cases;
    private final StageResultRepository results;
    private final ObjectMapper mapper;
    private final Clock clock;

    public L3Escalation(PaymentTransitions transitions, ReviewCaseCreator cases, StageResultRepository results,
                        ObjectMapper mapper, Clock clock) {
        this.transitions = transitions;
        this.cases = cases;
        this.results = results;
        this.mapper = mapper;
        this.clock = clock;
    }

    /**
     * @param caseId     existing case to reuse (RFI return), or null for a new case
     * @param reasonCode stored as reason_code on the payment (for example SCREENING_INCOMPLETE, AI_UNAVAILABLE)
     * @param extra      extra line for the officer's reason list; may be null
     */
    public Mono<Void> escalate(PaymentRequest request, String caseId, List<String> floors, String reasonCode,
                               Reason extra, String causationId) {
        return escalate(request, caseId, floors, reasonCode, extra, causationId, Map.of());
    }

    /** @param extraFields more columns to set in the same update (ai_level, security_event, ...) */
    public Mono<Void> escalate(PaymentRequest request, String caseId, List<String> floors, String reasonCode,
                               Reason extra, String causationId, Map<String, Object> extraFields) {
        String id = caseId != null ? caseId : ReviewCaseCreator.newCaseId(clock);
        Change change = Change.to(PaymentState.REVIEW_PENDING_L3, reasonCode, causationId)
                .with("case_id", id).with("review_tier", "OFFICER").with("floors", floors);
        extraFields.forEach(change::with);
        return transitions.apply(request, change)
                .flatMap(l3 -> Mono.zip(payload(StageResultRepository.SCREENING, l3.requestId()),
                                payload(StageResultRepository.AI, l3.requestId()),
                                aiEventId(l3.requestId()))
                        .flatMap(t -> cases.request(l3, id, "L3", floors, extra, nullable(t.getT1()),
                                nullable(t.getT2()), causationId, t.getT3().isEmpty() ? null : t.getT3())));
    }

    /**
     * The payment was released by the AI, but a QA case is queued so a human validates the AI clear (it does not hold the payment).
     * Every AI clear gets one when orchestrator.routing.track-all-ai-clears is true (default), else only the AI's G-10 sample.
     */
    public Mono<Void> queueQaCase(PaymentRequest released, List<String> floors, String causationId) {
        String id = ReviewCaseCreator.newCaseId(clock);
        return Mono.zip(payload(StageResultRepository.SCREENING, released.requestId()),
                        payload(StageResultRepository.AI, released.requestId()), aiEventId(released.requestId()))
                .flatMap(t -> cases.request(released, id, "QA", floors,
                        new Reason("AI_CLEARED", "Cleared by AI " + aiLevelText(t.getT2())
                                + "; the payment has been released and this record is here for a human to validate"),
                        nullable(t.getT1()), nullable(t.getT2()), causationId, t.getT3().isEmpty() ? null : t.getT3()));
    }

    private static String aiLevelText(JsonNode ai) {
        String level = ai == null ? "" : ai.path("ai_level_reached").asString("");
        return level.isEmpty() ? "" : level + " (" + ("L1".equals(level) ? "on the score alone" : "after the L2 reasoning pass") + ")";
    }

    private Mono<JsonNode> payload(String collection, String requestId) {
        return results.find(collection, requestId)
                .map(doc -> mapper.readTree(doc.get("payload", Document.class).toJson()))
                .defaultIfEmpty(NullNode.getInstance());
    }

    private Mono<String> aiEventId(String requestId) {
        return results.find(StageResultRepository.AI, requestId).map(d -> d.getString("event_id")).defaultIfEmpty("");
    }

    private static JsonNode nullable(JsonNode n) {
        return n == null || n.isNull() ? null : n;
    }
}
