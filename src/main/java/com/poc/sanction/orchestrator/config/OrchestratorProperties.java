package com.poc.sanction.orchestrator.config;

import java.util.Set;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** All tunables (service skill section 11). Every value can be overridden by an environment variable. */
@ConfigurationProperties(prefix = "orchestrator")
public record OrchestratorProperties(
        Kafka kafka,
        Retry retry,
        Timeouts timeouts,
        Routing routing,
        Ai ai,
        Status status,
        Screening screening,
        int consumerConcurrency,
        int outboxPollMs) {

    public record Kafka(String bootstrapServers, String security) {
    }

    /** @param attempts total send attempts, same event_id each time */
    public record Retry(int attempts, long backoffMs) {
    }

    public record Timeouts(long screeningMs, long aiMs, boolean resendOnce) {
    }

    /**
     * @param aiL2MayClearFloorL2 when false (default, policy SCP-8.1 / 8.2 unresolved) a floor-L2 payment goes to L3
     * @param rfiDays             business days before an RFI_PENDING payment returns to L3
     * @param l3DueHours          hours until an L3 case is due (due_at on review.requested)
     * @param trackAllAiClears    true (default): every payment the AI releases (L1 or L2) also gets a QA case so a human can validate it;
     *                            false: only the sample the AI service picks (floor G-10)
     */
    public record Routing(boolean aiL2MayClearFloorL2, int rfiDays, int l3DueHours, boolean trackAllAiClears,
                          Set<String> releaseLevels) {
    }

    /** @param enabled false is the AI kill switch (floor G-08) */
    public record Ai(boolean enabled) {
    }

    /** @param publishMode ALL_TRANSITIONS (default) or FINAL_ONLY */
    public record Status(String publishMode) {
    }

    /** @param windowMs the matching window the screening service is told to use (timeout_ms in the request) */
    public record Screening(int windowMs) {
    }
}
