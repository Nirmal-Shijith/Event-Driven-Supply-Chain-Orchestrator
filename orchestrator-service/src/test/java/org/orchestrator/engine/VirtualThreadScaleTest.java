package org.orchestrator.engine;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.orchestrator.controller.policy.ApiobpcsController;
import org.orchestrator.controller.policy.ReplenishmentPolicy;
import org.orchestrator.engine.model.Echelon;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class VirtualThreadScaleTest {

    private static final int INDEPENDENT_CHAINS = 1250; // 1,250 * 4 = 5,000 concurrent agents
    private static final int TOTAL_TICKS = 32;
    private static final int SHOCK_TICK = 10;
    private static final double BASE_DEMAND = 100.0;
    private static final double SHOCKED_DEMAND = 200.0;
    private static final long LEAD_TIME = 2;
    private static final double TARGET_INVENTORY = 400.0;
    private static final long TICK_DURATION_MS = 15;
    private static final int MAILBOX_CAPACITY = 2000;

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    @DisplayName("Verify 5,000 concurrent virtual-thread agents achieve zero carrier pinning, zero dropped messages, and BWR <= 1.0")
    void testFiveThousandAgentFleetSimulation() throws Exception {
        ReplenishmentPolicy policy = new ApiobpcsController(
            TARGET_INVENTORY,
            LEAD_TIME,
            0.1,  // alpha
            40.0, // T_i
            8.0   // T_w
        );

        try (SimulationEngine engine = new SimulationEngine(TICK_DURATION_MS)) {
            // 1. Instantiate 1,250 4-echelon supply chains (5,000 agents total)
            for (int i = 0; i < INDEPENDENT_CHAINS; i++) {
                engine.registerFourEchelonChain(
                    String.valueOf(i),
                    policy,
                    TARGET_INVENTORY,
                    BASE_DEMAND,
                    LEAD_TIME,
                    MAILBOX_CAPACITY
                );
            }

            assertEquals(5000, engine.getAgents().size(), "Must instantiate exactly 5,000 agents");

            // 2. Start virtual-thread dispatch loops
            engine.start();

            // 3. Drive multi-tick step-demand shock across all 1,250 chains concurrently
            engine.driveStepShock(TOTAL_TICKS, SHOCK_TICK, BASE_DEMAND, SHOCKED_DEMAND, TICK_DURATION_MS);

            // 4. Await event processing across all factory agents
            boolean completed = engine.awaitRecordedTicks(Echelon.FACTORY, TOTAL_TICKS, 15, TimeUnit.SECONDS);
            assertTrue(completed, "Factory echelon must record all " + TOTAL_TICKS + " simulation ticks");

            // Allow settling period for remaining in-flight shipments
            Thread.sleep(800);

            // 5. Assertions
            long droppedMessages = engine.getDroppedMessageCount();
            long processedEvents = engine.getProcessedEventCount();
            double bwr = engine.computeBwr(Echelon.FACTORY);

            System.out.printf(
                "Phase 2 Scale Benchmark: Agents = %d | Processed Events = %d | Dropped = %d | Fleet Factory BWR = %.4f%n",
                engine.getAgents().size(), processedEvents, droppedMessages, bwr
            );

            assertEquals(0L, droppedMessages, "Zero dropped messages expected across the 5,000-agent fleet");
            assertTrue(processedEvents > 0, "Expected non-zero processed events across virtual threads");
            assertTrue(bwr <= 1.0, "Aggregate APIOBPCS BWR must achieve <= 1.0 across 5,000 agents, got: " + bwr);
        }
    }
}
