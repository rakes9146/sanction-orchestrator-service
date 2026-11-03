package com.poc.sanction.orchestrator.messaging;

/** The record can never be processed (bad JSON, schema failure, unknown type): DLQ it and commit the offset. */
public class PoisonEventException extends RuntimeException {
    public PoisonEventException(String reason) {
        super(reason);
    }
}
