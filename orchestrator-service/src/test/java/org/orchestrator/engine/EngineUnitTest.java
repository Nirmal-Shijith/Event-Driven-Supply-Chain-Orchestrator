package org.orchestrator.engine;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.controller.model.AgentState;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.controller.policy.NaiveOrderUpToPolicy;
import org.orchestrator.engine.agent.SupplyChainAgent;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.engine.router.InMemoryEventRouter;
import org.orchestrator.engine.scheduler.TransitDelayScheduler;
import org.orchestrator.engine.telemetry.SlidingWindowBwrTracker;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class EngineUnitTest {

    @Test
    @DisplayName("InMemoryEventRouter handles routing and bounded backpressure")
    void testRouterBackpressure() {
        InMemoryEventRouter router = new InMemoryEventRouter(50);
        TransitDelayScheduler scheduler = new TransitDelayScheduler(router, 10);
        SlidingWindowBwrTracker tracker = new SlidingWindowBwrTracker();

        // Agent with a tiny mailbox of capacity 2
        SupplyChainAgent agent = new SupplyChainAgent(
            "test-agent",
            Echelon.RETAILER,
            new AgentState("test-agent", 100, 0, 0, 100),
            new NaiveOrderUpToPolicy(100),
            null,
            null,
            1,
            2,
            router,
            scheduler,
            tracker
        );

        router.registerAgent(agent);

        DomainEvent e1 = new DomainEvent.DemandObserved(UUID.randomUUID().toString(), "test-agent", "SKU", "REG", 10, 1, Instant.now());
        DomainEvent e2 = new DomainEvent.DemandObserved(UUID.randomUUID().toString(), "test-agent", "SKU", "REG", 10, 2, Instant.now());
        DomainEvent e3 = new DomainEvent.DemandObserved(UUID.randomUUID().toString(), "test-agent", "SKU", "REG", 10, 3, Instant.now());

        assertTrue(router.route("test-agent", e1));
        assertTrue(router.route("test-agent", e2));
        // Mailbox is now full (capacity 2). Next offer should time out and trigger backpressure
        assertFalse(router.route("test-agent", e3, 10, TimeUnit.MILLISECONDS));
        assertEquals(1, router.getDroppedMessageCount());

        scheduler.close();
    }

    @Test
    @DisplayName("SlidingWindowBwrTracker calculates variance and BWR correctly")
    void testTrackerVarianceCalculation() {
        SlidingWindowBwrTracker tracker = new SlidingWindowBwrTracker();

        // Demand: tick 0=100, tick 1=200
        tracker.recordDemand("r-1", 0, 100);
        tracker.recordDemand("r-1", 1, 200);

        // Factory Order: tick 0=100, tick 1=200 -> variance identical, BWR = 1.0
        tracker.recordOrder(Echelon.FACTORY, "f-1", 0, 100);
        tracker.recordOrder(Echelon.FACTORY, "f-1", 1, 200);

        assertEquals(1.0, tracker.computeBwr(Echelon.FACTORY), 1e-6);

        // Smoothed Factory Order: tick 0=120, tick 1=180 -> smaller variance, BWR < 1.0
        SlidingWindowBwrTracker smoothedTracker = new SlidingWindowBwrTracker();
        smoothedTracker.recordDemand("r-1", 0, 100);
        smoothedTracker.recordDemand("r-1", 1, 200);
        smoothedTracker.recordOrder(Echelon.FACTORY, "f-1", 0, 120);
        smoothedTracker.recordOrder(Echelon.FACTORY, "f-1", 1, 180);

        assertTrue(smoothedTracker.computeBwr(Echelon.FACTORY) < 1.0);
    }
}
