package org.orchestrator.controller.policy;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.controller.model.AgentState;
import org.orchestrator.controller.model.DomainEvent;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

public class PolicyUnitTest {

    @Test
    @DisplayName("AgentState enforces non-negativity and immutability invariants")
    void testAgentStateValidation() {
        AgentState state = new AgentState("retailer-1", 150.0, 10.0, 200.0, 100.0);
        assertEquals("retailer-1", state.agentId());
        assertEquals(150.0, state.onHandInventory());
        assertEquals(10.0, state.backorders());
        assertEquals(140.0, state.netInventory());
        assertEquals(200.0, state.pipelineInventory());
        assertEquals(100.0, state.smoothedDemand());

        AgentState updated = state.withOnHandInventory(250.0)
            .withBackorders(0.0)
            .withPipelineInventory(180.0)
            .withSmoothedDemand(110.0);

        assertEquals(150.0, state.onHandInventory(), "Original state must remain immutable");
        assertEquals(250.0, updated.onHandInventory());
        assertEquals(250.0, updated.netInventory());

        assertThrows(IllegalArgumentException.class, () -> new AgentState(null, 10, 0, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new AgentState(" ", 10, 0, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new AgentState("a", -1, 0, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new AgentState("a", 0, -1, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new AgentState("a", 0, 0, -1, 0));
        assertThrows(IllegalArgumentException.class, () -> new AgentState("a", 0, 0, 0, -1));
    }

    @Test
    @DisplayName("ApiobpcsController compact constructor enforces parameter domain invariants")
    void testApiobpcsControllerConstructorGuards() {
        assertDoesNotThrow(() -> new ApiobpcsController(200.0, 2.0, 0.5, 2.0, 1.0));
        assertDoesNotThrow(() -> new ApiobpcsController(0.0, 0.0, 1.0, 1.0, 1.0));

        assertThrows(IllegalArgumentException.class, () -> new ApiobpcsController(-1.0, 2.0, 0.5, 2.0, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new ApiobpcsController(200.0, -0.5, 0.5, 2.0, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new ApiobpcsController(200.0, 2.0, 0.0, 2.0, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new ApiobpcsController(200.0, 2.0, 1.01, 2.0, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new ApiobpcsController(200.0, 2.0, 0.5, 0.99, 1.0));
        assertThrows(IllegalArgumentException.class, () -> new ApiobpcsController(200.0, 2.0, 0.5, 2.0, 0.99));
    }

    @Test
    @DisplayName("DomainEvent variants enforce composite partitionKey region:skuId")
    void testDomainEvents() {
        Instant now = Instant.now();

        DomainEvent.DemandObserved demand = new DomainEvent.DemandObserved("e-1", "retailer-1", "SKU-99", "EU-CENTRAL", 50.0, 10L, now);
        assertEquals("EU-CENTRAL:SKU-99", demand.partitionKey());
        assertEquals(50.0, demand.quantity());

        DomainEvent.OrderPlaced order = new DomainEvent.OrderPlaced("e-2", "wholesaler-1", "SKU-99", "EU-CENTRAL", 75.0, 11L, now);
        assertEquals("EU-CENTRAL:SKU-99", order.partitionKey());
        assertEquals(75.0, order.quantity());

        DomainEvent.ShipmentDispatched shipment = new DomainEvent.ShipmentDispatched("e-3", "factory-1", "dist-1", "SKU-99", "EU-CENTRAL", 100.0, 12L, now);
        assertEquals("EU-CENTRAL:SKU-99", shipment.partitionKey());
        assertEquals(100.0, shipment.quantity());

        DomainEvent.StockoutOccurred stockout = new DomainEvent.StockoutOccurred("e-4", "retailer-1", "SKU-99", "EU-CENTRAL", 25.0, 13L, now);
        assertEquals("EU-CENTRAL:SKU-99", stockout.partitionKey());
        assertEquals(25.0, stockout.unfilledQuantity());
    }

    @Test
    @DisplayName("NaiveOrderUpToPolicy computes reactive order deficit correctly")
    void testNaivePolicy() {
        NaiveOrderUpToPolicy policy = new NaiveOrderUpToPolicy(200.0);

        AgentState state = new AgentState("node-1", 150.0, 0.0, 0.0, 0.0);
        ReplenishmentDecision decision = policy.computeReplenishment(state, 100.0);

        assertEquals(150.0, decision.orderQuantity());
        assertEquals(100.0, decision.nextState().smoothedDemand());

        AgentState surplusState = new AgentState("node-1", 300.0, 0.0, 0.0, 0.0);
        assertEquals(0.0, policy.calculateOrder(surplusState, 50.0));
    }

    @Test
    @DisplayName("Edge Case: Zero demand produces zero orders when inventory is balanced")
    void testZeroDemandEdgeCase() {
        NaiveOrderUpToPolicy naive = new NaiveOrderUpToPolicy(200.0);
        ApiobpcsController apiobpcs = new ApiobpcsController(200.0, 2.0, 0.2, 4.0, 2.0);

        AgentState balancedState = new AgentState("node-1", 200.0, 0.0, 0.0, 0.0);
        assertEquals(0.0, naive.calculateOrder(balancedState, 0.0));
        assertEquals(0.0, apiobpcs.calculateOrder(balancedState, 0.0));
    }

    @Test
    @DisplayName("Edge Case: Negative order proposals are clamped to 0.0 (surplus inventory/pipeline)")
    void testClampingNegativeOrders() {
        NaiveOrderUpToPolicy naive = new NaiveOrderUpToPolicy(100.0);
        ApiobpcsController apiobpcs = new ApiobpcsController(100.0, 2.0, 0.5, 1.0, 1.0);

        // Huge on-hand surplus: 500 on hand vs 100 target
        AgentState surplusState = new AgentState("node-1", 500.0, 0.0, 200.0, 100.0);

        double naiveOrder = naive.calculateOrder(surplusState, 50.0);
        double apiobpcsOrder = apiobpcs.calculateOrder(surplusState, 50.0);

        assertEquals(0.0, naiveOrder, "Naive must clamp negative order to 0");
        assertEquals(0.0, apiobpcsOrder, "APIOBPCS must clamp negative order to 0");
    }

    @Test
    @DisplayName("Edge Case: Ti=1.0, Tw=1.0, alpha=1.0 equivalence to reactive ordering (L=0)")
    void testEquivalenceToReactiveOrdering() {
        double targetInventory = 300.0;
        NaiveOrderUpToPolicy naive = new NaiveOrderUpToPolicy(targetInventory);

        // Alpha=1.0 (no EWMA lag), Ti=1.0 (instant stock deficit correction), Tw=1.0, L=0 (zero lead-time pipeline)
        ApiobpcsController equivalentController = new ApiobpcsController(
            targetInventory,
            0.0, // leadTime L = 0
            1.0, // alpha = 1.0
            1.0, // Ti = 1.0
            1.0  // Tw = 1.0
        );

        AgentState testState = new AgentState("node-1", 180.0, 20.0, 0.0, 50.0);
        double demand = 125.0;

        ReplenishmentDecision naiveDecision = naive.computeReplenishment(testState, demand);
        ReplenishmentDecision apiobpcsDecision = equivalentController.computeReplenishment(testState, demand);

        assertEquals(naiveDecision.orderQuantity(), apiobpcsDecision.orderQuantity(), 1e-9,
            "APIOBPCS with alpha=1, Ti=1, Tw=1, L=0 must be mathematically identical to NaiveOrderUpToPolicy");
        assertEquals(265.0, apiobpcsDecision.orderQuantity(), 1e-9);
    }
}
