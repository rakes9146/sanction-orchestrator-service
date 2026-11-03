package com.poc.sanction.orchestrator.parser;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import com.poc.sanction.orchestrator.repository.FormatConfigRepository;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Finds the parser for a format. A format is usable only when it has an enabled {@code format_configs} row AND a parser
 * bean: adding a format is a new parser class plus a row, nothing else. Otherwise the payment is UNSUPPORTED_FORMAT.
 */
@Component
public class ParserRegistry {

    private final Map<String, MessageParser> parsers;
    private final FormatConfigRepository configs;

    public ParserRegistry(List<MessageParser> parsers, FormatConfigRepository configs) {
        this.parsers = parsers.stream().collect(Collectors.toMap(MessageParser::format, Function.identity()));
        this.configs = configs;
    }

    public Mono<CanonicalPayment> parse(InboundPayment payment) {
        return configs.findEnabled(payment.format())
                .flatMap(config -> {
                    MessageParser parser = parsers.get(payment.format());
                    return parser == null ? Mono.<CanonicalPayment>error(unsupported(payment.format()))
                            : parser.parse(payment);
                })
                .switchIfEmpty(Mono.error(() -> unsupported(payment.format())));
    }

    private static ParseFailure unsupported(String format) {
        return new ParseFailure("UNSUPPORTED_FORMAT", "format not supported or disabled: " + format);
    }
}
