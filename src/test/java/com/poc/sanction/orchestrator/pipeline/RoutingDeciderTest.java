package com.poc.sanction.orchestrator.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import com.poc.sanction.orchestrator.config.OrchestratorProperties;
import com.poc.sanction.orchestrator.config.OrchestratorProperties.Ai;
import com.poc.sanction.orchestrator.config.OrchestratorProperties.Kafka;
import com.poc.sanction.orchestrator.config.OrchestratorProperties.Retry;
import com.poc.sanction.orchestrator.config.OrchestratorProperties.Routing;
import com.poc.sanction.orchestrator.config.OrchestratorProperties.Screening;
import com.poc.sanction.orchestrator.config.OrchestratorProperties.Status;
import com.poc.sanction.orchestrator.config.OrchestratorProperties.Timeouts;
import com.poc.sanction.orchestrator.pipeline.RoutingDecider.Decision;
import com.poc.sanction.orchestrator.pipeline.RoutingDecider.Input;
import com.poc.sanction.orchestrator.pipeline.RoutingDecider.Route;
import java.io.IOException;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** One test per rule of service skill section 8, including the floor union and the L2 switch. */
class RoutingDeciderTest {

    static OrchestratorProperties props(boolean l2MayClear) {
        return props(l2MayClear, false);
    }

    static OrchestratorProperties props(boolean l2MayClear, boolean trackAllAiClears) {
        return new OrchestratorProperties(new Kafka("x", "PLAINTEXT"), new Retry(3, 500),
                new Timeouts(2000, 45000, true), new Routing(l2MayClear, 5, 24, trackAllAiClears, l2MayClear ? Set.of("L1", "L2") : Set.of("L1")), new Ai(true),
                new Status("ALL_TRANSITIONS"), new Screening(150), 1, 100);
    }

    private final RoutingDecider decider;

    RoutingDeciderTest() throws IOException {
        this.decider = new RoutingDecider(new FloorEvaluator(), props(false));
    }

    private static Input ai(String route, Set<String> screeningFloors, Set<String> aiFloors, boolean security,
                            boolean clearAllowed, boolean qa) {
        return new Input(null, "COMPLETED", route, screeningFloors, aiFloors, security, clearAllowed, qa, "L1");
    }

    @Test
    void rule3_aiClearedWithNoFloorsReleases() {
        Decision d = decider.decide(ai("AUTO_CLEARED", Set.of(), Set.of(), false, false, false));
        assertThat(d.route()).isEqualTo(Route.RELEASE);
        assertThat(d.rule()).isEqualTo("R3");
        assertThat(d.qaCase()).isFalse();
    }

    @Test
    void rule3_qaSampleOfAClearAlsoQueuesAQaCase() {
        Decision d = decider.decide(ai("AUTO_CLEARED", Set.of(), Set.of(), false, false, true));
        assertThat(d.route()).isEqualTo(Route.RELEASE);
        assertThat(d.qaCase()).isTrue();
    }

    @Test
    void trackAllAiClears_everyAiReleaseGetsAQaCase_evenWithoutTheAiSample() throws IOException {
        RoutingDecider all = new RoutingDecider(new FloorEvaluator(), props(true, true));
        Decision r3 = all.decide(ai("AUTO_CLEARED", Set.of(), Set.of(), false, false, false));
        assertThat(r3.route()).isEqualTo(Route.RELEASE);
        assertThat(r3.qaCase()).isTrue();
        Decision r5 = all.decide(ai("AUTO_CLEARED", Set.of(), Set.of("G-11"), false, true, false));    // floor L2, cleared by the AI L2 gate
        assertThat(r5.rule()).isEqualTo("R5-CLEAR");
        assertThat(r5.qaCase()).isTrue();
    }

    @Test
    void trackAllAiClears_neverCreatesAQaCaseForAPaymentThatGoesToL3() throws IOException {
        RoutingDecider all = new RoutingDecider(new FloorEvaluator(), props(false, true));
        assertThat(all.decide(ai("L3", Set.of(), Set.of(), false, false, false)).qaCase()).isFalse();
        assertThat(all.decide(ai("AUTO_CLEARED", Set.of("G-01"), Set.of(), false, false, false)).qaCase()).isFalse();
    }

    @Test
    void rule4_aiProposesL3() {
        Decision d = decider.decide(ai("L3", Set.of(), Set.of(), false, false, false));
        assertThat(d.route()).isEqualTo(Route.L3);
        assertThat(d.rule()).isEqualTo("R4");
    }

    @Test
    void rule4_anL3FloorOverridesAnAiClear() {
        Decision d = decider.decide(ai("AUTO_CLEARED", Set.of("G-01"), Set.of(), false, true, false));
        assertThat(d.route()).isEqualTo(Route.L3);
        assertThat(d.rule()).isEqualTo("R4");
    }

    @Test
    void floorsFromScreeningAndAiAreUnited() {
        Decision d = decider.decide(ai("L3", Set.of("G-03"), Set.of("G-04"), false, false, false));
        assertThat(d.floors()).containsExactlyInAnyOrder("G-03", "G-04");
    }

    @Test
    void securityEventAddsFloorG05AndForcesL3() {
        Decision d = decider.decide(ai("AUTO_CLEARED", Set.of(), Set.of(), true, true, false));
        assertThat(d.floors()).contains("G-05");
        assertThat(d.route()).isEqualTo(Route.L3);
    }

    @Test
    void rule5_floorL2OnlyGoesToL3WhenTheSwitchIsOff() {
        Decision d = decider.decide(ai("AUTO_CLEARED", Set.of("G-03"), Set.of(), false, true, false));
        assertThat(d.route()).isEqualTo(Route.L3);
        assertThat(d.rule()).isEqualTo("R5-L3");
    }

    @Test
    void rule5_floorL2CanBeClearedWhenTheSwitchIsOnAndTheGatePassed() throws IOException {
        RoutingDecider on = new RoutingDecider(new FloorEvaluator(), props(true));
        assertThat(on.decide(ai("AUTO_CLEARED", Set.of("G-03"), Set.of(), false, true, false)).route())
                .isEqualTo(Route.RELEASE);
        assertThat(on.decide(ai("AUTO_CLEARED", Set.of("G-03"), Set.of(), false, false, false)).route())
                .isEqualTo(Route.L3);
    }

    @Test
    void rule2_failedAiResultGoesToL3WithG07() {
        Decision d = decider.decide(new Input(null, "FAILED", null, Set.of(), Set.of(), false, false, false, null));
        assertThat(d.route()).isEqualTo(Route.L3);
        assertThat(d.rule()).isEqualTo("R2");
        assertThat(d.floors()).contains("G-07");
    }

    @Test
    void rule2_timeoutAndKillSwitch() {
        Decision timeout = decider.decide(new Input("AI_TIMEOUT", null, null, Set.of(), Set.of(), false, false, false, null));
        assertThat(timeout.floors()).contains("G-07");
        Decision kill = decider.decide(new Input("AI_KILL_SWITCH", null, null, Set.of(), Set.of(), false, false, false, null));
        assertThat(kill.floors()).contains("G-08");
        assertThat(kill.route()).isEqualTo(Route.L3);
    }

    @Test
    void onlyAConfiguredAiLevelMayRelease() {
        for (String level : new String[] {"L2", null}) {
            Decision d = decider.decide(new Input(null, "COMPLETED", "AUTO_CLEARED", Set.of(), Set.of(), false, true,
                    false, level));
            assertThat(d.route()).isEqualTo(Route.L3);
            assertThat(d.rule()).isEqualTo("R4-LEVEL");
        }
    }

    @Test
    void hitsLeftOutByScreeningNeedAHuman() {
        Decision d = decider.decide(ai("AUTO_CLEARED", Set.of("G-12"), Set.of(), false, true, false));
        assertThat(d.route()).isEqualTo(Route.L3);
    }

    @Test
    void aiCanNeverProduceAnythingButReleaseOrL3() {
        for (String route : new String[] {"AUTO_CLEARED", "L3", "REJECT", "BLOCK", "", "L2"}) {
            Route r = decider.decide(ai(route, Set.of(), Set.of(), false, true, false)).route();
            assertThat(r).isIn(Route.RELEASE, Route.L3);
        }
        assertThat(decider.decide(ai("REJECT", Set.of(), Set.of(), false, true, false)).route()).isEqualTo(Route.L3);
    }
}
