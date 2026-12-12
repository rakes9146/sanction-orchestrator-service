package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.audit.AuditPublisher;
import com.poc.sanction.orchestrator.audit.AuditPublisher.Ctx;
import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.dto.ReviewRequestedPayload;
import com.poc.sanction.orchestrator.dto.ReviewRequestedPayload.Reason;
import com.poc.sanction.orchestrator.messaging.Topics;
import com.poc.sanction.orchestrator.outbox.EventFactory;
import com.poc.sanction.orchestrator.outbox.OutboxRepository;
import com.poc.sanction.orchestrator.repository.ReviewLinkRepository;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.poc.sanction.orchestrator.util.Ids;

/**
 * Builds and queues review.requested.v1 (an L3 case, or a QA case that does not hold the payment) and records the
 * case in review_links. Call it AFTER the payment has moved to REVIEW_PENDING_L3, so payment_version is the version
 * the officer must quote in the decision.
 */
@Component
public class ReviewCaseCreator {

    /** Human-readable text for the reason list (the floor ids come from shared-contracts section 8). */
    private static final Map<String, String> FLOOR_TEXT = Map.ofEntries(
            Map.entry("G-01", "Listed name, sanctioned country or hard hit (S1-R01 / R04 / R06 / R07)"),
            Map.entry("G-02", "Banned BIC or restricted IFSC (S1-R02 / R03)"),
            Map.entry("G-03", "Location word found in text (S2-R04)"),
            Map.entry("G-04", "Concealment phrase or stripped fields (S2-R09 / S1-R05 / L1-07)"),
            Map.entry("G-05", "Prompt-injection text or AI manipulation flag (PA-03 / L1-09)"),
            Map.entry("G-06", "AI output invalid or cited clause not in policy"),
            Map.entry("G-07", "Screening incomplete or AI unavailable / timed out"),
            Map.entry("G-08", "AI kill switch is on"),
            Map.entry("G-09", "Location label conflict reported by the AI"),
            Map.entry("G-11", "Name in text, vessel / port marker or goods keyword (S2-R05 / R07 / R08)"),
            Map.entry("G-12", "More listed parties matched than screening reports; not all were reviewed"));

    /** Hit values the review desk shows; list_* and listed_name identify the OFAC / UN record. */
    private static final List<String> HIT_FIELDS = List.of("rule_id", "field_path", "matched_text",
            "watchlist_entry_id", "list_source", "list_reference", "listed_name", "listed_name_kind");
    private static final String LIST_ENTRY = "list_entry";
    private static final String PRIMARY_NAME = "name";
    private static final String PROGRAMS = "programs";
    private static final String LIST_PRIMARY_NAME = "list_primary_name";
    private static final String SIMILARITY = "similarity";

    private final EventFactory events;
    private final OutboxRepository outbox;
    private final ReviewLinkRepository links;
    private final AuditPublisher audit;
    private final OrchestratorProperties props;
    private final ObjectMapper mapper;
    private final Clock clock;

    public ReviewCaseCreator(EventFactory events, OutboxRepository outbox, ReviewLinkRepository links,
                             AuditPublisher audit, OrchestratorProperties props, ObjectMapper mapper, Clock clock) {
        this.events = events;
        this.outbox = outbox;
        this.links = links;
        this.audit = audit;
        this.props = props;
        this.mapper = mapper;
        this.clock = clock;
    }

    public static String newCaseId(Clock clock) {
        return "case_" + Ids.ulid(clock.instant());
    }

    /**
     * @param payment          the payment as it is AFTER the transition (case_id already set on it for L3)
     * @param tier             L3 or QA
     * @param floors           union of floors that apply
     * @param extraReason      extra reason, for example the AI route or an RFI return; may be null
     * @param screeningPayload the stored screening.result payload (for the hits list); may be null
     * @param aiPayload        the stored ai.review.result payload (case pack, score, event ref); may be null
     */
    public Mono<Void> request(PaymentRequest payment, String caseId, String tier, List<String> floors,
                              Reason extraReason, JsonNode screeningPayload, JsonNode aiPayload, String causationId,
                              String aiEventId) {
        List<Reason> reasons = new ArrayList<>();
        floors.forEach(f -> reasons.add(new Reason(f, FLOOR_TEXT.getOrDefault(f, f))));
        if (extraReason != null) {
            reasons.add(extraReason);
        }
        JsonNode parsed = mapper.valueToTree(payment.parsedMessage());
        ReviewRequestedPayload payload = new ReviewRequestedPayload(caseId, tier, "NORMAL", payment.paymentVersion(),
                payment.sourceSystem(), payment.txnRef(), payment.format(), amount(parsed),
                parties(parsed), reasons, payment.screeningOutcome(), floors,
                aiPayload == null || aiPayload.path("alert_score").isMissingNode() ? null
                        : aiPayload.path("alert_score").asDouble(),
                aiEventId == null ? null : "ai.review.result event " + aiEventId,
                aiPayload == null || aiPayload.path("case_pack").isNull() ? null : aiPayload.path("case_pack"),
                hits(screeningPayload), clock.instant().plus(Duration.ofHours(props.routing().l3DueHours())).toString(),
                aiPayload == null || !aiPayload.path("ai_level_reached").isString() ? null : aiPayload.path("ai_level_reached").asString());
        var event = events.create(Topics.REVIEW_REQUESTED, "ReviewRequested", payment.paymentId(),
                payment.requestId(), causationId, payment.traceparent(), payload, false);
        Ctx ctx = new Ctx(payment.requestId(), payment.paymentId(), event.eventId(), payment.traceparent());
        return links.open(caseId, payment.requestId(), payment.paymentId(), tier, payment.paymentVersion())
                .then(outbox.enqueue(event))
                .then(audit.record(ctx, "REVIEW_REQUESTED", "REVIEW", "SUCCESS", tier + " case " + caseId + " requested",
                        Map.of("case_id", caseId, "tier", tier, "floors", floors,
                                "payment_version", payment.paymentVersion())));
    }

    private static Map<String, String> amount(JsonNode parsed) {
        Map<String, String> m = new LinkedHashMap<>();
        m.put("value", parsed.path("amount").path("value").asString(null));
        m.put("currency", parsed.path("amount").path("currency").asString(null));
        return m;
    }

    private static Map<String, String> parties(JsonNode parsed) {
        Map<String, String> m = new LinkedHashMap<>();
        for (JsonNode p : parsed.path("parties")) {
            String role = p.path("role").asString("");
            if (role.equals("DEBTOR")) {
                m.put("debtor", p.path("name").asString(null));
            } else if (role.equals("CREDITOR")) {
                m.put("creditor", p.path("name").asString(null));
            }
        }
        return m;
    }

    private List<JsonNode> hits(JsonNode screeningPayload) {
        List<JsonNode> out = new ArrayList<>();
        if (screeningPayload == null) {
            return out;
        }
        for (JsonNode h : screeningPayload.path("hits")) {
            var n = mapper.createObjectNode();
            HIT_FIELDS.forEach(field -> n.put(field, h.path(field).asString(null)));
            if (h.path(SIMILARITY).isNumber()) {
                n.put(SIMILARITY, h.path(SIMILARITY).asDouble());
            }
            JsonNode entry = h.path(LIST_ENTRY);
            n.put(LIST_PRIMARY_NAME, entry.path(PRIMARY_NAME).asString(null));
            if (entry.path(PROGRAMS).isArray()) {
                n.set(PROGRAMS, entry.path(PROGRAMS));
            }
            out.add(n);
        }
        return out;
    }
}
