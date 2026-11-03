package com.poc.sanction.orchestrator.messaging;

import java.util.List;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.ReactiveHealthIndicator;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** DOWN when any consumer stopped because a record kept failing (its offset was not committed). */
@Component("listeners")
public class ListenersHealthIndicator implements ReactiveHealthIndicator {

    private final List<ReactiveKafkaListener> listeners;

    public ListenersHealthIndicator(List<ReactiveKafkaListener> listeners) {
        this.listeners = listeners;
    }

    @Override
    public Mono<Health> health() {
        List<String> failed = listeners.stream().filter(ReactiveKafkaListener::hasFailed)
                .map(ReactiveKafkaListener::name).toList();
        return Mono.just(failed.isEmpty() ? Health.up().build()
                : Health.down().withDetail("stopped_consumers", failed).build());
    }
}
