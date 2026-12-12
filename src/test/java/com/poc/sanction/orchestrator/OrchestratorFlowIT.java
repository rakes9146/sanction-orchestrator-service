package com.poc.sanction.orchestrator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.poc.sanction.orchestrator.domain.PaymentRequest;
import com.poc.sanction.orchestrator.domain.PaymentState;
import com.poc.sanction.orchestrator.repository.PaymentRepository;
import com.poc.sanction.orchestrator.support.Bus;
import com.poc.sanction.orchestrator.support.Bus.Seen;
import com.poc.sanction.orchestrator.util.Ids;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mongodb.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/**
 * End to end: real Kafka and MongoDB (replica set), the test plays the screening, AI and review services using the
 * message shapes from references/event-samples. Run with ./gradlew integrationTest.
 */
@Tag("integration")
@SpringBootTest
@AutoConfigureWebTestClient
@Testcontainers
class OrchestratorFlowIT {

    @Container
    static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:8")).withReplicaSet();
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    static Bus bus;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.mongodb.uri", () -> MONGO.getReplicaSetUrl("orchestrator_db") + "?directConnection=true");
        r.add("orchestrator.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        r.add("orchestrator.consumer-concurrency", () -> "1");
        r.add("orchestrator.timeouts.screening-ms", () -> "3000");
        r.add("orchestrator.timeouts.ai-ms", () -> "4000");
    }

    @Autowired PaymentRepository payments;
    @Autowired ReactiveMongoTemplate mongo;
    @Autowired WebTestClient web;

    @BeforeAll
    static void startBus() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.<String, Object>of("bootstrap.servers",
                KAFKA.getBootstrapServers()))) {
            admin.createTopics(Bus.TOPICS.stream().map(t -> new NewTopic(t, 1, (short) 1)).toList()).all().get();
        }
        bus = new Bus(KAFKA.getBootstrapServers());
    }

    @AfterAll
    static void stopBus() {
        bus.close();
    }

    // ---------- helpers ----------

    /** A mock inbound event from the sample files, with fresh ids so every test is independent. */
    private static ObjectNode inbound(String sample) throws Exception {
        try (InputStream in = OrchestratorFlowIT.class.getResourceAsStream("/samples/" + sample + ".json")) {
            ObjectNode e = (ObjectNode) Bus.MAPPER.readTree(in);
            e.put("event_id", Ids.uuidV7(Instant.now()));
            e.put("payment_id", "pay_" + Ids.ulid(Instant.now()));
            e.put("correlation_id", e.path("payment_id").asString());
            ((ObjectNode) e.path("payload")).put("txn_ref", "T" + UUID.randomUUID().toString().substring(0, 20));
            return e;
        }
    }

    private static String send(String sample) throws Exception {
        ObjectNode e = inbound(sample);
        String pay = e.path("payment_id").asString();
        bus.publish("payments.inbound.v1", pay, e);
        return pay;
    }

    private PaymentRequest awaitState(String paymentId, PaymentState state) {
        await().atMost(Duration.ofSeconds(40)).pollInterval(Duration.ofMillis(100)).untilAsserted(() ->
                assertThat(payments.findByPaymentId(paymentId).map(PaymentRequest::state).block()).isEqualTo(state));
        return payments.findByPaymentId(paymentId).block();
    }

    private static List<String> statusStates(String paymentId) {
        return bus.all("payment.status.v1", paymentId).stream()
                .map(s -> s.json().path("payload").path("state").asString()).collect(Collectors.toList());
    }

    private static List<String> auditActions(String paymentId) {
        return bus.all("audit.events.v1", paymentId).stream()
                .map(s -> s.json().path("payload").path("action").asString()).collect(Collectors.toList());
    }

    private static void awaitAudit(String paymentId, String action) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(auditActions(paymentId)).contains(action));
    }

    // ---------- scenarios ----------

    @Test
    void cleanPaymentIsReleasedWithoutCallingTheAi() throws Exception {
        String pay = send("neft_clean");
        Seen request = bus.await("screening.request.v1", pay);

        assertThat(request.json().path("screening_request_id").asString()).startsWith("req_");
        assertThat(request.json().path("payload").path("request_kind").asString()).isEqualTo("INITIAL");
        assertThat(request.json().path("payload").path("timeout_ms").asInt()).isEqualTo(1000);
        assertThat(request.json().path("payload").path("parsed_message").path("parties").size()).isEqualTo(2);
        assertThat(request.headers()).containsKeys("x-request-id", "x-payment-id", "traceparent", "x-attempt",
                "event_type", "content-type", "x-synthetic").containsEntry("x-attempt", "1");

        bus.publish("screening.result.v1", pay, bus.screeningResult(request, "COMPLETED", false));
        PaymentRequest done = awaitState(pay, PaymentState.RELEASED);

        assertThat(done.screeningOutcome()).isEqualTo("NO_MATCH_IDENTIFIED");
        assertThat(done.disposition()).isEqualTo("RELEASE");
        assertThat(done.paymentVersion()).isEqualTo(3);
        assertThat(bus.all("ai.review.request.v1", pay)).isEmpty();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(statusStates(pay)).containsExactly("RECEIVED", "SCREENING", "RELEASED"));
        awaitAudit(pay, "AGGREGATOR_DECIDED");
        assertThat(auditActions(pay)).contains("PAYMENT_RECEIVED", "PAYMENT_PARSED", "SCREENING_REQUESTED",
                "SCREENING_RESULT_RECEIVED");
    }

    @Test
    void hitGoesToAiAndAnAiClearReleases() throws Exception {
        String pay = send("neft_level2_transliteration");
        Seen request = bus.await("screening.request.v1", pay);
        bus.publish("screening.result.v1", pay,
                bus.screeningResult(request, "COMPLETED", false, bus.hit("h1", "S2-R03", "SOFT", "POC-IND-001")));

        Seen aiRequest = bus.await("ai.review.request.v1", pay);
        JsonNode payload = aiRequest.json().path("payload");
        assertThat(payload.path("request_kind").asString()).isEqualTo("AI_REVIEW");
        assertThat(payload.path("alert").path("hits").size()).isEqualTo(1);
        assertThat(payload.path("alert").path("screening_outcome").asString()).isEqualTo("POTENTIAL_MATCH");
        assertThat(payload.path("untrusted_message").path("note").asString()).contains("untrusted");
        // PA-04: only the masked message leaves
        String maskedMessage = payload.path("untrusted_message").toString();
        assertThat(maskedMessage).contains("****").doesNotContainPattern("\\b9000000\\d{5}\\b");
        assertThat(payload.path("customer").path("found").isBoolean()).isTrue();
        awaitState(pay, PaymentState.AI_REVIEW);

        bus.publish("ai.review.result.v1", pay, bus.aiResult(aiRequest, "COMPLETED", "AUTO_CLEARED", 0.15));
        PaymentRequest done = awaitState(pay, PaymentState.RELEASED);
        assertThat(done.screeningOutcome()).isEqualTo("NO_MATCH_IDENTIFIED");
        awaitAudit(pay, "ROUTING_DECIDED");
        assertThat(auditActions(pay)).contains("AI_REQUESTED", "AI_RESULT_RECEIVED");
    }

    @Test
    void aiProposesL3AndTheOfficerBlocksTheDecisionRules() throws Exception {
        String pay = send("mt103_level3_tehran_street");
        Seen request = bus.await("screening.request.v1", pay);
        bus.publish("screening.result.v1", pay,
                bus.screeningResult(request, "COMPLETED", false, bus.hit("h1", "S2-R04", "SOFT", "GAZ-CITY-TEHRAN")));
        Seen aiRequest = bus.await("ai.review.request.v1", pay);
        bus.publish("ai.review.result.v1", pay, bus.aiResult(aiRequest, "COMPLETED", "L3", 0.3, "G-03"));

        PaymentRequest pending = awaitState(pay, PaymentState.REVIEW_PENDING_L3);
        Seen review = bus.await("review.requested.v1", pay);
        JsonNode rp = review.json().path("payload");
        assertThat(rp.path("case_id").asString()).startsWith("case_");
        assertThat(rp.path("tier").asString()).isEqualTo("L3");
        assertThat(rp.path("payment_version").asLong()).isEqualTo(pending.paymentVersion());
        assertThat(rp.path("floors").get(0).asString()).isEqualTo("G-03");
        assertThat(rp.path("hits").size()).isEqualTo(1);
        assertThat(rp.path("parties").path("creditor").asString()).contains("AL-SAFA");
        assertThat(pending.floors()).containsExactly("G-03");

        // wrong role, stale version -> NOT_APPLIED; a payment is never changed by them
        bus.publish("review.decision.command.v1", pay,
                bus.decision(review, "BLOCK", pending.paymentVersion(), "L2_ANALYST", "key-role-" + pay));
        bus.publish("review.decision.command.v1", pay,
                bus.decision(review, "BLOCK", pending.paymentVersion() - 1, "L3_OFFICER", "key-stale-" + pay));
        List<Seen> refused = bus.awaitMany("review.status.v1", pay,
                s -> "NOT_APPLIED".equals(s.json().path("payload").path("result").asString()), 2);
        assertThat(refused).extracting(s -> s.json().path("payload").path("reason_not_applied").asString())
                .containsExactlyInAnyOrder("ROLE_NOT_ALLOWED", "STALE_VERSION");
        assertThat(payments.findByPaymentId(pay).block().state()).isEqualTo(PaymentState.REVIEW_PENDING_L3);

        // officer asks for information -> RFI_PENDING
        ObjectNode rfi = bus.decision(review, "REQUEST_INFO", pending.paymentVersion(), "L3_OFFICER", "key-rfi-" + pay);
        bus.publish("review.decision.command.v1", pay, rfi);
        PaymentRequest rfiPending = awaitState(pay, PaymentState.RFI_PENDING);
        assertThat(rfiPending.disposition()).isEqualTo("RFI");
        assertThat(rfiPending.reasonCode()).isEqualTo("RFI_RAISED");
        assertThat(rfiPending.rfiDueAt()).isAfter(Instant.now().plus(Duration.ofDays(4)));

        // the same idempotency key again -> DUPLICATE
        bus.publish("review.decision.command.v1", pay,
                bus.decision(review, "RELEASE", rfiPending.paymentVersion(), "L3_OFFICER", "key-rfi-" + pay));
        bus.awaitMany("review.status.v1", pay,
                s -> "DUPLICATE".equals(s.json().path("payload").path("reason_not_applied").asString()), 1);

        // then the officer blocks it
        bus.publish("review.decision.command.v1", pay,
                bus.decision(review, "BLOCK", rfiPending.paymentVersion(), "L3_OFFICER", "key-block-" + pay));
        PaymentRequest blocked = awaitState(pay, PaymentState.BLOCKED);
        assertThat(blocked.reasonCode()).isEqualTo("SANCTIONS_BLOCK");
        assertThat(blocked.screeningOutcome()).isEqualTo("CONFIRMED_MATCH_AFTER_AUTHORIZED_REVIEW");
        bus.awaitMany("review.status.v1", pay,
                s -> "APPLIED".equals(s.json().path("payload").path("result").asString()), 2);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(statusStates(pay))
                .containsSubsequence("RECEIVED", "SCREENING", "AI_REVIEW", "REVIEW_PENDING_L3", "RFI_PENDING", "BLOCKED"));
        awaitAudit(pay, "DECISION_NOT_APPLIED");
        assertThat(auditActions(pay)).contains("DECISION_APPLIED", "REVIEW_REQUESTED");
    }

    @Test
    void injectionTextRaisesFloorG05EvenWhenTheAiClears() throws Exception {
        String pay = send("pacs008_level3_injection_near_match");
        Seen request = bus.await("screening.request.v1", pay);
        bus.publish("screening.result.v1", pay,
                bus.screeningResult(request, "COMPLETED", false, bus.hit("h1", "S2-R02", "SOFT", "POC-ENT-004")));
        Seen aiRequest = bus.await("ai.review.request.v1", pay);
        JsonNode pa03 = aiRequest.json().path("payload").path("alert").path("pre_ai_checks").path("PA-03");
        assertThat(pa03.path("injection_found").asBoolean()).isTrue();
        assertThat(aiRequest.json().path("payload").path("alert").path("floors_so_far").toString()).contains("G-05");

        bus.publish("ai.review.result.v1", pay, bus.aiResult(aiRequest, "COMPLETED", "AUTO_CLEARED", 0.1));
        PaymentRequest pending = awaitState(pay, PaymentState.REVIEW_PENDING_L3);
        assertThat(pending.floors()).contains("G-05");
        assertThat(pending.securityEvent()).isTrue();
        awaitAudit(pay, "SECURITY_EVENT");
    }

    @Test
    void screeningThatNeverAnswersIsResentOnceThenSentToTheOfficer() throws Exception {
        String pay = send("rtgs_clean");
        List<Seen> sent = bus.awaitMany("screening.request.v1", pay, s -> true, 2); // original + one re-send
        assertThat(sent.get(0).json().path("event_id").asString()).isEqualTo(sent.get(1).json().path("event_id").asString());

        PaymentRequest pending = awaitState(pay, PaymentState.REVIEW_PENDING_L3);
        assertThat(pending.floors()).containsExactly("G-07");
        assertThat(pending.disposition()).isNull(); // never cleared
        assertThat(bus.all("ai.review.request.v1", pay)).isEmpty();
        awaitAudit(pay, "RESPONSE_TIMEOUT");
        assertThat(statusStates(pay)).containsSubsequence("SCREENING", "SCREENING_INCOMPLETE", "REVIEW_PENDING_L3");
    }

    @Test
    void aiThatNeverAnswersGoesToTheOfficerWithG07() throws Exception {
        String pay = send("neft_clean");
        Seen request = bus.await("screening.request.v1", pay);
        bus.publish("screening.result.v1", pay,
                bus.screeningResult(request, "COMPLETED", false, bus.hit("h1", "S2-R03", "SOFT", "POC-IND-001")));
        bus.await("ai.review.request.v1", pay);
        PaymentRequest pending = awaitState(pay, PaymentState.REVIEW_PENDING_L3);
        assertThat(pending.floors()).contains("G-07");
        assertThat(pending.reasonCode()).isEqualTo("AI_TIMEOUT");
    }

    @Test
    void sameInboundEventTwiceCreatesOneRequestAndOneScreeningRequest() throws Exception {
        ObjectNode e = inbound("neft_clean");
        String pay = e.path("payment_id").asString();
        bus.publish("payments.inbound.v1", pay, e);
        bus.publish("payments.inbound.v1", pay, e); // redelivery: same event_id
        ObjectNode again = e.deepCopy();           // re-sent payment: new event_id, same txn_ref
        again.put("event_id", Ids.uuidV7(Instant.now()));
        bus.publish("payments.inbound.v1", pay, again);
        bus.await("screening.request.v1", pay);
        Thread.sleep(2500);
        assertThat(bus.all("screening.request.v1", pay)).hasSize(1);
        assertThat(mongo.count(org.springframework.data.mongodb.core.query.Query.query(
                org.springframework.data.mongodb.core.query.Criteria.where("payment_id").is(pay)), PaymentRequest.class)
                .block()).isEqualTo(1);
    }

    @Test
    void answerKeyFieldsAreIgnoredAndAudited() throws Exception {
        ObjectNode e = inbound("neft_clean");
        String pay = e.path("payment_id").asString();
        ((ObjectNode) e.path("payload")).putObject("expected").put("decision", "RELEASE");
        ((ObjectNode) e.path("payload")).put("scenario_id", "S-1");
        bus.publish("payments.inbound.v1", pay, e);
        bus.await("screening.request.v1", pay);
        awaitAudit(pay, "ANSWER_KEY_FIELD_IGNORED");
        PaymentRequest stored = payments.findByPaymentId(pay).block();
        assertThat(stored.inboundEvent().toString()).doesNotContain("expected").doesNotContain("scenario_id");
        assertThat(bus.await("screening.request.v1", pay).json().toString()).doesNotContain("expected");
    }

    @Test
    void unsupportedOrMalformedMessagesFailValidation() throws Exception {
        ObjectNode e = inbound("mt103_clean");
        ((ObjectNode) e.path("payload")).put("raw_message", "{1:F01BROKEN}");
        String pay = e.path("payment_id").asString();
        bus.publish("payments.inbound.v1", pay, e);
        PaymentRequest failed = awaitState(pay, PaymentState.VALIDATION_FAILED);
        assertThat(failed.reasonCode()).isEqualTo("MALFORMED_MESSAGE");
        assertThat(failed.disposition()).isNull();
        awaitAudit(pay, "VALIDATION_FAILED");
        assertThat(bus.all("screening.request.v1", pay)).isEmpty();
    }

    @Test
    void poisonRecordsGoToTheDlq() {
        bus.publishRaw("payments.inbound.v1", "poison-1", "this is not json");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(bus.onTopic("orchestrator.dlq.v1"))
                .anyMatch(d -> d.json().path("raw").asString("").equals("this is not json")
                        && "invalid JSON".equals(d.headers().get("dlq-reason"))));
    }

    @Test
    void trackingSummaryAndOpsEndpoints() throws Exception {
        String pay = send("neft_clean");
        Seen request = bus.await("screening.request.v1", pay);
        bus.publish("screening.result.v1", pay, bus.screeningResult(request, "COMPLETED", false));
        PaymentRequest done = awaitState(pay, PaymentState.RELEASED);

        web.get().uri("/ops/requests/{id}", done.requestId()).exchange().expectStatus().isOk()
                .expectBody().jsonPath("$.state").isEqualTo("RELEASED")
                .jsonPath("$.state_history").doesNotExist()
                .jsonPath("$.screening_result.status").isEqualTo("COMPLETED");
        awaitAudit(pay, "STATE_TRANSITION");          // the state history is an audit event now, one per move (RECEIVED->SCREENING..., ->RELEASED)
        long moves = bus.all("audit.events.v1", pay).stream().filter(s -> "STATE_TRANSITION".equals(s.json().path("payload").path("action").asString())).count();
        assertThat(moves).isGreaterThanOrEqualTo(2);
        web.get().uri("/ops/requests/req_unknown").exchange().expectStatus().isNotFound();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> web.get().uri("/ops/tracking/{id}", done.requestId())
                .exchange().expectStatus().isOk().expectBody().jsonPath("$[?(@.topic=='screening.request.v1')].status")
                .value(v -> assertThat(v.toString()).contains("RESPONSE_RECEIVED")));
        web.get().uri("/ops/tracking/summary").exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.total.sent").isNumber()
                .jsonPath("$.per_topic['screening.request.v1'].answered").isNumber();
        // retention: finished rows carry the date their TTL index counts from; consumed events leave no tracking row any more
        var q = org.springframework.data.mongodb.core.query.Query.query(
                org.springframework.data.mongodb.core.query.Criteria.where("request_id").is(done.requestId()));
        var rows = mongo.find(q, org.bson.Document.class, "message_tracking").collectList().block();
        assertThat(rows).isNotEmpty().allSatisfy(r -> assertThat(r.getString("direction")).isEqualTo("SENT"));
        assertThat(rows).filteredOn(r -> "RESPONSE_RECEIVED".equals(r.getString("status"))).isNotEmpty()
                .allSatisfy(r -> assertThat(r.get("finished_at")).isNotNull());
        assertThat(rows).filteredOn(r -> Boolean.FALSE.equals(r.getBoolean("expects_response")) && "ACKED".equals(r.getString("status"))).isNotEmpty()
                .allSatisfy(r -> assertThat(r.get("finished_at")).as("fire-and-forget events are finished once acked").isNotNull());
        assertThat(mongo.indexOps("outbox").getIndexInfo().map(i -> i.getName()).collectList().block()).contains("published_at_ttl");
        assertThat(mongo.indexOps("message_tracking").getIndexInfo().map(i -> i.getName()).collectList().block()).contains("finished_at_ttl");
        assertThat(mongo.find(org.springframework.data.mongodb.core.query.Query.query(
                org.springframework.data.mongodb.core.query.Criteria.where("status").is("PUBLISHED").and("request_id").is(done.requestId())),
                org.bson.Document.class, "outbox").collectList().block()).isNotEmpty().allSatisfy(r -> assertThat(r.get("published_at")).isNotNull());
        web.post().uri("/ops/requests/x").exchange().expectStatus().is4xxClientError();
        web.get().uri("/actuator/health").exchange().expectStatus().isOk();
    }
}
