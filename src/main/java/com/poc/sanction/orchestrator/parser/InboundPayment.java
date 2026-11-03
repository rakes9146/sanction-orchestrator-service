package com.poc.sanction.orchestrator.parser;

import tools.jackson.databind.JsonNode;

/**
 * The payload of {@code payments.inbound.v1} as the parsers need it.
 *
 * @param rawMessage a JSON object (NEFT / RTGS) or a JSON string holding the SWIFT text or the XML
 */
public record InboundPayment(
        String sourceSystem,
        String txnRef,
        String format,
        String formatVersion,
        String channel,
        String direction,
        String amountValue,
        String amountCurrency,
        String contentType,
        JsonNode rawMessage) {
}
