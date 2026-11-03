package com.poc.sanction.orchestrator.messaging;

import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.util.retry.Retry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * One consumer group on one topic. For every record: decode, run the handler (retry 3 x 500 ms on temporary errors),
 * then commit. Poison records go to the DLQ and are committed. If the handler still fails after the retries the stream
 * stops WITHOUT committing, so a restart re-reads the record; health then reports DOWN.
 */
public class ReactiveKafkaListener implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ReactiveKafkaListener.class);

    private final String name;
    private final String topic;
    private final String group;
    private final EventHandler handler;
    private final OrchestratorProperties props;
    private final ObjectMapper mapper;
    private final DlqPublisher dlq;
    private final List<Disposable> subscriptions = new ArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicBoolean failed = new AtomicBoolean();

    public ReactiveKafkaListener(String name, String topic, String group, EventHandler handler,
                                 OrchestratorProperties props, ObjectMapper mapper, DlqPublisher dlq) {
        this.name = name;
        this.topic = topic;
        this.group = group;
        this.handler = handler;
        this.props = props;
        this.mapper = mapper;
        this.dlq = dlq;
    }

    public String name() {
        return name;
    }

    public boolean hasFailed() {
        return failed.get();
    }

    @Override
    public void start() {
        // The one place that subscribes: something has to start the stream. Business code never subscribes.
        for (int i = 0; i < props.consumerConcurrency(); i++) {
            subscriptions.add(KafkaReceiver.create(receiverOptions(i)).receive()
                    .concatMap(this::process)
                    .subscribe(v -> { }, this::stopOnError));
        }
        running.set(true);
        log.info("listener started name={} topic={} group={} concurrency={}", name, topic, group,
                props.consumerConcurrency());
    }

    private Mono<Void> process(ReceiverRecord<String, byte[]> record) {
        RecordMeta meta = new RecordMeta(record.topic(), record.partition(), record.offset());
        return Mono.fromCallable(() -> decode(record.value()))
                .flatMap(envelope -> handler.handle(envelope, meta)
                        .retryWhen(Retry.fixedDelay(3, Duration.ofMillis(500))
                                .filter(e -> !(e instanceof PoisonEventException))
                                .doBeforeRetry(s -> log.warn("retrying {} offset={} after {}", name, record.offset(),
                                        s.failure().toString()))
                                .onRetryExhaustedThrow((spec, signal) -> signal.failure())))
                .onErrorResume(PoisonEventException.class,
                        e -> dlq.publish(record, e.getClass().getSimpleName(), e.getMessage()))
                .then(Mono.defer(() -> record.receiverOffset().commit()));
    }

    /** Bytes -> envelope, or PoisonEventException when it is not JSON or misses a mandatory envelope field. */
    JsonNode decode(byte[] bytes) {
        JsonNode root;
        try {
            root = mapper.readTree(bytes);
        } catch (RuntimeException e) {
            throw new PoisonEventException("invalid JSON");
        }
        if (root == null || !root.isObject()) {
            throw new PoisonEventException("not a JSON object");
        }
        for (String field : List.of("event_id", "event_type", "payment_id")) {
            if (!root.path(field).isString()) {
                throw new PoisonEventException("missing envelope field: " + field);
            }
        }
        if (!root.path("payload").isObject()) {
            throw new PoisonEventException("missing payload");
        }
        return root;
    }

    private void stopOnError(Throwable error) {
        failed.set(true);
        log.error("listener {} stopped, offset NOT committed: {}", name, error.toString(), error);
    }

    private ReceiverOptions<String, byte[]> receiverOptions(int index) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafka().bootstrapServers());
        cfg.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        cfg.put(ConsumerConfig.CLIENT_ID_CONFIG, name + "-" + index);
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cfg.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return ReceiverOptions.<String, byte[]>create(cfg).subscription(List.of(topic));
    }

    @Override
    public void stop() {
        subscriptions.forEach(Disposable::dispose);
        subscriptions.clear();
        running.set(false);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}
