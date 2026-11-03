package com.poc.sanction.orchestrator.web;

import com.poc.sanction.orchestrator.repository.PaymentRepository;
import com.poc.sanction.orchestrator.repository.StageResultRepository;
import com.poc.sanction.orchestrator.tracking.MessageTracker;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

/** Read-only operations endpoints. No write endpoint exists. */
@RestController
@RequestMapping("/ops")
public class OpsController {

    private final PaymentRepository payments;
    private final StageResultRepository results;
    private final MessageTracker tracker;
    private final ReactiveMongoTemplate mongo;

    public OpsController(PaymentRepository payments, StageResultRepository results, MessageTracker tracker,
                         ReactiveMongoTemplate mongo) {
        this.payments = payments;
        this.results = results;
        this.tracker = tracker;
        this.mongo = mongo;
    }

    /** State, stage results and floors of one request. The history of its state changes is in the audit service (action STATE_TRANSITION). */
    @GetMapping("/requests/{requestId}")
    public Mono<Map<String, Object>> request(@PathVariable String requestId) {
        return payments.findByRequestId(requestId)
                .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND, "unknown request id")))
                .flatMap(p -> Mono.zip(
                        results.find(StageResultRepository.SCREENING, requestId).map(d -> d.get("payload"))
                                .defaultIfEmpty(Map.of()),
                        results.find(StageResultRepository.AI, requestId).map(d -> d.get("payload"))
                                .defaultIfEmpty(Map.of()))
                        .map(t -> {
                            Map<String, Object> out = new LinkedHashMap<>();
                            out.put("request_id", p.requestId());
                            out.put("payment_id", p.paymentId());
                            out.put("source_system", p.sourceSystem());
                            out.put("txn_ref", p.txnRef());
                            out.put("format", p.format());
                            out.put("state", p.state().name());
                            out.put("screening_outcome", p.screeningOutcome());
                            out.put("disposition", p.disposition());
                            out.put("payment_version", p.paymentVersion());
                            out.put("ai_level", p.aiLevel());
                            out.put("floors", p.floors());
                            out.put("security_event", p.securityEvent());
                            out.put("reason_code", p.reasonCode());
                            out.put("case_id", p.caseId());
                            out.put("created_at", p.createdAt());
                            out.put("updated_at", p.updatedAt());
                            out.put("screening_result", t.getT1());
                            out.put("ai_result", t.getT2());
                            return out;
                        }));
    }

    /** Sent / acked / answered / failed / timed-out counts per topic and in total. */
    @GetMapping("/tracking/summary")
    public Mono<Map<String, Object>> summary() {
        return tracker.summary();
    }

    @GetMapping("/tracking/{requestId}")
    public Mono<List<Document>> tracking(@PathVariable String requestId) {
        return tracker.forRequest(requestId).collectList();
    }
}
