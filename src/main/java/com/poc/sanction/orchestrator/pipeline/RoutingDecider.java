package com.poc.sanction.orchestrator.pipeline;

import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.springframework.stereotype.Component;

/**
 * The routing decision (service skill section 8). A pure function: same input, same answer, no I/O.
 * The AI can only propose AUTO_CLEARED or L3; it can never reject or block.
 */
@Component
public class RoutingDecider {

    public enum Route { RELEASE, L3 }

    private static final String AUTO_CLEARED = "AUTO_CLEARED";

    /**
     * @param failureTrigger  AI_UNAVAILABLE, AI_TIMEOUT or AI_KILL_SWITCH when there is no usable AI result, else null
     * @param aiStatus        status of the ai.review.result (COMPLETED / FAILED); null when failureTrigger is set
     * @param proposedRoute   AUTO_CLEARED or L3 from the AI
     * @param floorsSoFar     floors from screening and PA-03
     * @param aiFloors        floors_applied by the AI service
     * @param securityEvent   injection found by PA-03 or L1-09
     * @param clearAllowed    l2.gate.clear_allowed from the AI service's final gate
     * @param qaSample        the AI service sampled this clear for QA (floor G-10)
     * @param aiLevel         the AI level that produced the result (L1 or L2); null when there is none
     */
    public record Input(String failureTrigger, String aiStatus, String proposedRoute, Set<String> floorsSoFar,
                        Set<String> aiFloors, boolean securityEvent, boolean clearAllowed, boolean qaSample,
                        String aiLevel) {
    }

    /** @param rule which rule of section 8 fired (R2, R3, R4, R4-LEVEL, R5-L3, R5-CLEAR) */
    public record Decision(Route route, String rule, Set<String> floors, String reason, boolean qaCase) {
    }

    private final FloorEvaluator floorEvaluator;
    private final OrchestratorProperties props;

    public RoutingDecider(FloorEvaluator floorEvaluator, OrchestratorProperties props) {
        this.floorEvaluator = floorEvaluator;
        this.props = props;
    }

    /** An AI release gets a QA case (the payment is still released) when every clear is tracked, or when the AI service sampled it. */
    private boolean validateClear(Input in) {
        return props.routing().trackAllAiClears() || in.qaSample();
    }

    public Decision decide(Input in) {
        Set<String> floors = new LinkedHashSet<>(in.floorsSoFar());
        floors.addAll(in.aiFloors());
        if (in.securityEvent()) {
            floors.add("G-05");
        }
        // rule 2: no usable AI answer -> a human decides
        String trigger = in.failureTrigger() != null ? in.failureTrigger()
                : !"COMPLETED".equals(in.aiStatus()) ? "AI_UNAVAILABLE" : null;
        if (trigger != null) {
            floors.addAll(floorEvaluator.floorsForTriggers(List.of(trigger)));
            return new Decision(Route.L3, "R2", floors, "no usable AI result (" + trigger + ")", false);
        }
        boolean autoCleared = AUTO_CLEARED.equals(in.proposedRoute());
        // only the configured AI levels (L1) may release; a clear proposed by any other level goes to a human
        if (autoCleared && (in.aiLevel() == null || !props.routing().releaseLevels().contains(in.aiLevel()))) {
            return new Decision(Route.L3, "R4-LEVEL", floors, "AI level " + in.aiLevel() + " may not release a payment",
                    false);
        }
        // rule 3: AI cleared and nothing raised a floor
        if (autoCleared && floors.isEmpty()) {
            return new Decision(Route.RELEASE, "R3", floors, "AI cleared, no floors", validateClear(in));
        }
        // rule 4: AI says L3, or any floor needs a human
        if (!autoCleared || FloorEvaluator.L3.equals(floorEvaluator.highestLevel(floors))) {
            return new Decision(Route.L3, "R4", floors, autoCleared
                    ? "floor requires L3: " + floors : "AI proposed " + in.proposedRoute(), false);
        }
        // rule 5: floors need AI L2 only; the switch says whether AI L2 may clear it
        if (props.routing().aiL2MayClearFloorL2() && in.clearAllowed()) {
            return new Decision(Route.RELEASE, "R5-CLEAR", floors, "floor L2 cleared by AI gate", validateClear(in));
        }
        return new Decision(Route.L3, "R5-L3", floors, "floor L2 and AI L2 may not clear it: " + floors, false);
    }
}
