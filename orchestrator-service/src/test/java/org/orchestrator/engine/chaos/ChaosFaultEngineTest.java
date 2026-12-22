package org.orchestrator.engine.chaos;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.controller.model.AgentState;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.controller.policy.ApiobpcsController;
import org.orchestrator.engine.agent.SupplyChainAgent;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.engine.router.InMemoryEventRouter;
import org.orchestrator.engine.scheduler.TransitDelayScheduler;
import org.orchestrator.engine.telemetry.SlidingWindowBwrTracker;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class ChaosFaultEngineTest {

    @Test
    @DisplayName("ChaosFaultEngine applies 3x lead-time transit multiplier")
    void testLeadTimeTransitMultiplier() {
        ChaosFaultEngine engine = ChaosFaultEngine.builder()
            .withLeadTimeMultiplier(3.0)
            .build();

        assertEquals(6, engine.calculateLeadTime("agent-1", 2));
        assertEquals(9, engine.calculateLeadTime("agent-1", 3));
        assertEquals(2, engine.getLeadTimeMultipliedCount());

        ChaosFaultEngine disabled = ChaosFaultEngine.disabled();
        assertEquals(2, disabled.calculateLeadTime("agent-1", 2));
        assertEquals(0, disabled.getLeadTimeMultipliedCount());
    }

    @Test
    @DisplayName("ChaosFaultEngine injects transient demand pulse on designated tick")
    void testTransientDemandPulse() {
        ChaosFaultEngine engine = ChaosFaultEngine.builder()
            .withTransientDemandPulse(10, 50.0)
            .build();

        assertEquals(100.0, engine.adjustDemand("retailer-1", 9, 100.0));
        assertEquals(150.0, engine.adjustDemand("retailer-1", 10, 100.0));
        assertEquals(100.0, engine.adjustDemand("retailer-1", 11, 100.0));
        assertEquals(1, engine.getDemandPulseInjectedCount());
    }

    @Test
    @DisplayName("SupplyChainAgent filters duplicate ShipmentDispatched events maintaining idempotency")
    void testDuplicateShipmentDeduplication() throws Exception {
        InMemoryEventRouter router = new InMemoryEventRouter();
        TransitDelayScheduler scheduler = new TransitDelayScheduler(router, 10);
        SlidingWindowBwrTracker tracker = new SlidingWindowBwrTracker();

        ChaosFaultEngine engine = ChaosFaultEngine.builder()
            .withDuplicateShipments(1.0)
            .build();

        AgentState initialState = new AgentState("retailer-1", 100.0, 0.0, 50.0, 100.0);
        ApiobpcsController policy = new ApiobpcsController(100.0, 2.0, 0.1, 40.0, 2.0);

        SupplyChainAgent agent = new SupplyChainAgent(
            "retailer-1",
            Echelon.RETAILER,
            initialState,
            policy,
            "wholesaler-1",
            null,
            2,
            100,
            router,
            scheduler,
            tracker,
            engine
        );

        router.registerAgent(agent);
        Thread agentThread = Thread.ofVirtual().start(agent);

        String duplicateEventId = UUID.randomUUID().toString();
        DomainEvent.ShipmentDispatched shipment1 = new DomainEvent.ShipmentDispatched(
            duplicateEventId,
            "wholesaler-1",
            "retailer-1",
            "SKU-1",
            "GLOBAL",
            50.0,
            1L,
            Instant.now()
        );
        DomainEvent.ShipmentDispatched shipmentDuplicate = new DomainEvent.ShipmentDispatched(
            duplicateEventId,
            "wholesaler-1",
            "retailer-1",
            "SKU-1",
            "GLOBAL",
            50.0,
            1L,
            Instant.now()
        );

        router.route("retailer-1", shipment1);
        router.route("retailer-1", shipmentDuplicate);

        Thread.sleep(150);
        agent.stop();
        agentThread.join(1000);
        scheduler.close();

        // 2 events processed by mailbox loop, but 1 duplicate filtered
        assertEquals(2, agent.getProcessedEventCount());
        assertEquals(1, agent.getDuplicateShipmentsFiltered());

        // On-hand inventory increased by 50 (not 100)
        assertEquals(150.0, agent.state().onHandInventory(), 1e-6);
        assertEquals(0.0, agent.state().pipelineInventory(), 1e-6);
    }
}
