package com.poc.sanction.orchestrator.messaging;

import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

/** Business handler for one topic. Throw {@link PoisonEventException} for events that can never succeed. */
@FunctionalInterface
public interface EventHandler {
    Mono<Void> handle(JsonNode envelope, RecordMeta meta);
}
