package com.poc.sanction.orchestrator.support;

import org.awaitility.Awaitility;

import com.poc.sanction.orchestrator.util.Ids;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Test stand-in for the other services: records every event the orchestrator publishes and publishes the events the
 * other services would send (screening result, AI result, review decision, inbound payments).
 */
public class Bus implements AutoCloseable {

    public static final List<String> TOPICS = List.of("payments.inbound.v1", "screening.request.v1",
            "screening.result.v1", "ai.review.request.v1", "ai.review.result.v1", "review.requested.v1",
            "review.decision.command.v1", "review.status.v1", "payment.status.v1", "audit.events.v1",
            "orchestrator.dlq.v1");

    public record Seen(String topic, String key, JsonNode json, Map<String, String> headers) {
    }

    public static final JsonMapper MAPPER = JsonMapper.builder().build();

    private final String bootstrap;
    private final List<Seen> seen = new CopyOnWriteArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final KafkaProducer<String, String> producer;
    private final Thread poller;

    public Bus(String bootstrap) {
        this.bootstrap = bootstrap;
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        this.producer = new KafkaProducer<>(p);
        this.poller = new Thread(this::poll, "test-bus");
        this.poller.setDaemon(true);
        this.poller.start();
    }

    private void poll() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "test-bus-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            c.subscribe(TOPICS);
            while (running.get()) {
                c.poll(Duration.ofMillis(200)).forEach(r -> {
                    try {
                        Map<String, String> headers = new java.util.HashMap<>();
                        r.headers().forEach(h -> headers.put(h.key(), new String(h.value())));
                        seen.add(new Seen(r.topic(), r.key(), MAPPER.readTree(r.value()), headers));
                    } catch (RuntimeException e) {
                        Map<String, String> headers = new java.util.HashMap<>();
                        r.headers().forEach(h -> headers.put(h.key(), new String(h.value())));
                        seen.add(new Seen(r.topic(), r.key(), MAPPER.createObjectNode().put("raw", r.value()),
                                headers));
                    }
                });
            }
        }
    }

    public List<Seen> all(String topic, String paymentId) {
        return seen.stream().filter(s -> s.topic().equals(topic)
                && paymentId.equals(s.json().path("payment_id").asString(null))).toList();
    }

    public List<Seen> onTopic(String topic) {
        return seen.stream().filter(s -> s.topic().equals(topic)).toList();
    }

    public Seen await(String topic, String paymentId, Predicate<Seen> match) {
        return awaitMany(topic, paymentId, match, 1).getFirst();
    }

    public List<Seen> awaitMany(String topic, String paymentId, Predicate<Seen> match, int count) {
        Awaitility.await().atMost(Duration.ofSeconds(40)).pollInterval(Duration.ofMillis(100))
                .until(() -> all(topic, paymentId).stream().filter(match).count() >= count);
        return all(topic, paymentId).stream().filter(match).toList();
    }

    public Seen await(String topic, String paymentId) {
        return await(topic, paymentId, s -> true);
    }

    public void publish(String topic, String key, JsonNode json) {
        producer.send(new ProducerRecord<>(topic, key, json.toString()));
        producer.flush();
    }

    public void publishRaw(String topic, String key, String raw) {
        producer.send(new ProducerRecord<>(topic, key, raw));
        producer.flush();
    }

    // ---- builders for the events other services would send ----

    public static ObjectNode envelope(String eventType, String producerName, String paymentId, String requestId,
                                      String causationId, ObjectNode payload) {
        ObjectNode e = MAPPER.createObjectNode();
        e.put("event_id", Ids.uuidV7(Instant.now()));
        e.put("event_type", eventType);
        e.put("event_version", 1);
        e.put("correlation_id", paymentId);
        e.put("causation_id", causationId);
        e.put("payment_id", paymentId);
        e.put("screening_request_id", requestId);
        e.put("producer", producerName);
        e.put("timestamp", Ids.timestamp(Instant.now()));
        e.put("schema_version", "1.0.0");
        e.putObject("trace_context").put("traceparent", "00-394bc4ee3c7ab02d14bc67fd0d2b0973-14f294afe8031ca1-01");
        e.set("payload", payload);
        return e;
    }

    public ObjectNode hit(String id, String ruleId, String severity, String watchlistId) {
        ObjectNode h = MAPPER.createObjectNode();
        h.put("hit_id", id);
        h.put("rule_id", ruleId);
        h.put("stage", "ADVANCED");
        h.put("severity", severity);
        h.put("field_id", "f3");
        h.put("field_path", "beneficiary.name");
        h.put("matched_text", "Mohd Abdul Hafiz");
        h.put("similarity", 0.97);
        h.put("watchlist_entry_id", watchlistId);
        h.putNull("floor_hint");
        return h;
    }

    /** screening.result.v1 answering {@code request}. */
    public ObjectNode screeningResult(Seen request, String status, boolean incomplete, ObjectNode... hits) {
        ObjectNode payload = MAPPER.createObjectNode();
        payload.put("request_kind", "INITIAL");
        payload.put("status", status);
        payload.put("incomplete", incomplete);
        payload.put("watchlist_version", "POC-WL-2026-10-01.1");
        payload.put("duration_ms", 20);
        var arr = payload.putArray("hits");
        for (ObjectNode h : hits) {
            arr.add(h);
        }
        payload.putArray("floor_hints");
        return answer("ScreeningCompleted", "sanction-check@1.0.0", request, payload);
    }

    public ObjectNode aiResult(Seen request, String status, String proposedRoute, double score, String... floors) {
        ObjectNode payload = MAPPER.createObjectNode();
        payload.put("status", status);
        payload.put("ai_level_reached", "L1");
        payload.put("proposed_route", proposedRoute);
        payload.put("alert_score", score);
        var f = payload.putArray("floors_applied");
        for (String s : floors) {
            f.add(s);
        }
        payload.put("security_event", false);
        payload.put("qa_sample", false);
        payload.putNull("l2");
        payload.putNull("case_pack");
        return answer("AiReviewCompleted", "sanction-ai@1.0.0", request, payload);
    }

    private static ObjectNode answer(String type, String producer, Seen request, ObjectNode payload) {
        return envelope(type, producer, request.json().path("payment_id").asString(),
                request.json().path("screening_request_id").asString(), request.json().path("event_id").asString(),
                payload);
    }

    public ObjectNode decision(Seen reviewRequested, String decision, long expectedVersion, String role,
                               String idempotencyKey) {
        ObjectNode payload = MAPPER.createObjectNode();
        payload.put("decision_id", "dec_" + Ids.ulid(Instant.now()));
        payload.put("case_id", reviewRequested.json().path("payload").path("case_id").asString());
        payload.put("decision", decision);
        payload.put("reason", "test");
        payload.put("rfi_text", "please send documents");
        payload.putObject("reviewer").put("user_id", "u-l3-001").put("role", role);
        payload.put("expected_payment_version", expectedVersion);
        payload.put("idempotency_key", idempotencyKey);
        payload.put("submitted_at", Ids.timestamp(Instant.now()));
        return answer("ReviewDecisionSubmitted", "sanction-review@1.0.0", reviewRequested, payload);
    }

    @Override
    public void close() {
        running.set(false);
        producer.close(Duration.ofSeconds(2));
    }
}
