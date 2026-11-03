package com.poc.sanction.orchestrator.repository;

/** The guarded update found a different payment_version: someone else changed the payment first. Retryable. */
public class StaleVersionException extends RuntimeException {
    public StaleVersionException(String requestId, long version) {
        super("payment " + requestId + " is no longer at version " + version);
    }
}
