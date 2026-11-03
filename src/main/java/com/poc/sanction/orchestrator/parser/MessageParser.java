package com.poc.sanction.orchestrator.parser;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import reactor.core.publisher.Mono;

/** One parser per supported format. Adding a format = a new bean + a format_configs row. */
public interface MessageParser {

    /** The {@code format} value this parser handles, for example NEFT. */
    String format();

    /** Emits the canonical payment, or errors with {@link ParseFailure}. Never throws for a missing optional role. */
    Mono<CanonicalPayment> parse(InboundPayment payment);
}
