package com.poc.sanction.orchestrator.messaging;

import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;
import reactor.kafka.sender.SenderRecord;

/** Sends undecodable or schema-invalid records to orchestrator.dlq.v1 with the original bytes and the reason. */
@Component
public class DlqPublisher implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(DlqPublisher.class);

    private final KafkaSender<String, byte[]> sender;

    public DlqPublisher(OrchestratorProperties props) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafka().bootstrapServers());
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        this.sender = KafkaSender.create(SenderOptions.<String, byte[]>create(cfg));
    }

    public Mono<Void> publish(ConsumerRecord<String, byte[]> original, String errorClass, String reason) {
        ProducerRecord<String, byte[]> out = new ProducerRecord<>(Topics.DLQ, original.key(), original.value());
        header(out, "dlq-reason", reason);
        header(out, "dlq-error-class", errorClass);
        header(out, "dlq-source-topic", original.topic());
        header(out, "dlq-source-partition", Integer.toString(original.partition()));
        header(out, "dlq-source-offset", Long.toString(original.offset()));
        return sender.send(Mono.just(SenderRecord.create(out, original.offset()))).then()
                .doOnSuccess(v -> log.warn("sent to DLQ topic={} partition={} offset={} reason={}",
                        original.topic(), original.partition(), original.offset(), reason));
    }

    private static void header(ProducerRecord<String, byte[]> r, String name, String value) {
        r.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void destroy() {
        sender.close();
    }
}
