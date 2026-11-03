package com.poc.sanction.orchestrator.parser;

/** Malformed or unsupported content. The payment becomes VALIDATION_FAILED with {@link #reasonCode()}. */
public class ParseFailure extends RuntimeException {

    private final String reasonCode;

    public ParseFailure(String reasonCode, String message) {
        super(message);
        this.reasonCode = reasonCode;
    }

    public String reasonCode() {
        return reasonCode;
    }
}
