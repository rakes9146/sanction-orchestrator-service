package com.poc.sanction.orchestrator.parser;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/** RTGS R41: same shape as NEFT, with sender_to_receiver_info as the text and value_date as the date. */
@Component
public class RtgsParser implements MessageParser {

    @Override
    public String format() {
        return "RTGS";
    }

    @Override
    public Mono<CanonicalPayment> parse(InboundPayment p) {
        return Mono.fromCallable(() -> JsonPaymentSupport.parse(p, "R41", "sender_to_receiver_info", "value_date"));
    }
}
