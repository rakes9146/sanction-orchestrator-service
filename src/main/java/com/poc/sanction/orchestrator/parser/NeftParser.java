package com.poc.sanction.orchestrator.parser;

import com.poc.sanction.orchestrator.domain.CanonicalPayment;
import com.poc.sanction.orchestrator.domain.CanonicalPayment.Amount;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

/** NEFT N06 as the mock sends it: a JSON object with sender / beneficiary. */
@Component
public class NeftParser implements MessageParser {

    @Override
    public String format() {
        return "NEFT";
    }

    @Override
    public Mono<CanonicalPayment> parse(InboundPayment p) {
        return Mono.fromCallable(() -> JsonPaymentSupport.parse(p, "N06", "remittance_info", "transaction_date"));
    }
}

/** Shared by NEFT and RTGS: the two POC JSON shapes differ only in the type code and the text / date field names. */
final class JsonPaymentSupport {

    private JsonPaymentSupport() {
    }

    static CanonicalPayment parse(InboundPayment p, String expectedType, String textField, String dateField) {
        JsonNode raw = p.rawMessage();
        if (raw == null || !raw.isObject()) {
            throw new ParseFailure("MALFORMED_MESSAGE", p.format() + " raw_message must be a JSON object");
        }
        if (!expectedType.equals(raw.path("message_type").asString(""))) {
            throw new ParseFailure("MALFORMED_MESSAGE", "message_type must be " + expectedType);
        }
        String amount = text(raw, "amount");
        String currency = text(raw, "currency");
        if (amount == null || currency == null) {
            throw new ParseFailure("MALFORMED_MESSAGE", "amount and currency are mandatory");
        }
        CanonicalBuilder b = new CanonicalBuilder();
        side(b, raw.path("sender"), "sender", "DEBTOR", "DEBTOR_AGENT");
        side(b, raw.path("beneficiary"), "beneficiary", "CREDITOR", "CREDITOR_AGENT");
        b.addFreeText(textField, "REMITTANCE", text(raw, textField));
        return b.build(p.format(), text(raw, "utr"), text(raw, dateField), new Amount(amount, currency),
                p.channel(), p.direction());
    }

    private static void side(CanonicalBuilder b, JsonNode n, String prefix, String partyRole, String agentRole) {
        if (!n.isObject()) {
            return;
        }
        String address = text(n, "address");
        b.addParty(partyRole, prefix + ".name", text(n, "name"), prefix + ".address", address,
                CanonicalBuilder.parseCommaAddress(address), prefix + ".account", text(n, "account_number"), null);
        b.addAgent(agentRole, prefix + ".ifsc", "IFSC", text(n, "ifsc"), "IN");
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.path(field);
        return v.isString() && !v.asString().isBlank() ? v.asString() : null;
    }
}
