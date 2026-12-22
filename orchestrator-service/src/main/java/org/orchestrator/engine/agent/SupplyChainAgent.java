package org.orchestrator.engine.agent;

import org.orchestrator.controller.model.AgentState;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.controller.policy.ReplenishmentDecision;
import org.orchestrator.controller.policy.ReplenishmentPolicy;
import org.orchestrator.engine.chaos.ChaosFaultEngine;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.engine.router.InMemoryEventRouter;
import org.orchestrator.engine.scheduler.TransitDelayScheduler;
import org.orchestrator.engine.telemetry.SlidingWindowBwrTracker;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lock-free actor-style supply chain agent executing a single-writer virtual-thread consumer loop.
 */
public class SupplyChainAgent implements Runnable {
    private final String agentId;
    private final Echelon echelon;
    private final ReplenishmentPolicy policy;
    private final String upstreamSupplierId;
    private final String downstreamCustomerId;
    private final long leadTime;
    private final ArrayBlockingQueue<DomainEvent> mailbox;
    private final InMemoryEventRouter router;
    private final TransitDelayScheduler delayScheduler;
    private final SlidingWindowBwrTracker bwrTracker;
    private final ChaosFaultEngine chaosEngine;
    private final AtomicLong processedEvents = new AtomicLong(0);

    // Single-writer thread confinement: state is read/mutated only by this agent's virtual thread
    private AgentState state;
    private volatile boolean running = true;

    // LRU deduplication set for incoming shipments (single-writer thread-confined, no locks required)
    private final Set<String> processedShipmentIds = Collections.newSetFromMap(
        new LinkedHashMap<String, Boolean>(1024, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > 4096;
            }
        }
    );
    private final AtomicLong duplicateShipmentsFiltered = new AtomicLong(0);

    public SupplyChainAgent(
        String agentId,
        Echelon echelon,
        AgentState initialState,
        ReplenishmentPolicy policy,
        String upstreamSupplierId,
        String downstreamCustomerId,
        long leadTime,
        int mailboxCapacity,
        InMemoryEventRouter router,
        TransitDelayScheduler delayScheduler,
        SlidingWindowBwrTracker bwrTracker
    ) {
        this(agentId, echelon, initialState, policy, upstreamSupplierId, downstreamCustomerId,
             leadTime, mailboxCapacity, router, delayScheduler, bwrTracker, ChaosFaultEngine.disabled());
    }

    public SupplyChainAgent(
        String agentId,
        Echelon echelon,
        AgentState initialState,
        ReplenishmentPolicy policy,
        String upstreamSupplierId,
        String downstreamCustomerId,
        long leadTime,
        int mailboxCapacity,
        InMemoryEventRouter router,
        TransitDelayScheduler delayScheduler,
        SlidingWindowBwrTracker bwrTracker,
        ChaosFaultEngine chaosEngine
    ) {
        this.agentId = agentId;
        this.echelon = echelon;
        this.state = initialState;
        this.policy = policy;
        this.upstreamSupplierId = upstreamSupplierId;
        this.downstreamCustomerId = downstreamCustomerId;
        this.leadTime = leadTime;
        this.mailbox = new ArrayBlockingQueue<>(mailboxCapacity);
        this.router = router;
        this.delayScheduler = delayScheduler;
        this.bwrTracker = bwrTracker;
        this.chaosEngine = (chaosEngine != null) ? chaosEngine : ChaosFaultEngine.disabled();
    }

    public String agentId() { return agentId; }
    public Echelon echelon() { return echelon; }
    public AgentState state() { return state; }
    public ReplenishmentPolicy policy() { return policy; }
    public String upstreamSupplierId() { return upstreamSupplierId; }
    public String downstreamCustomerId() { return downstreamCustomerId; }
    public long leadTime() { return leadTime; }
    public ArrayBlockingQueue<DomainEvent> mailbox() { return mailbox; }
    public long getProcessedEventCount() { return processedEvents.get(); }
    public long getDuplicateShipmentsFiltered() { return duplicateShipmentsFiltered.get(); }
    public ChaosFaultEngine chaosEngine() { return chaosEngine; }

    public void stop() {
        this.running = false;
    }

    @Override
    public void run() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                DomainEvent event = mailbox.poll(50, TimeUnit.MILLISECONDS);
                if (event != null) {
                    processEvent(event);
                    processedEvents.incrementAndGet();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private void processEvent(DomainEvent event) {
        switch (event) {
            case DomainEvent.ShipmentDispatched shipment -> handleShipmentArrival(shipment);
            case DomainEvent.DemandObserved demand -> handleDemand(demand.quantity(), demand.tick(), demand.skuId(), demand.region(), true);
            case DomainEvent.OrderPlaced order -> handleDemand(order.quantity(), order.tick(), order.skuId(), order.region(), false);
            case DomainEvent.StockoutOccurred ignored -> {}
        }
    }

    private void handleShipmentArrival(DomainEvent.ShipmentDispatched shipment) {
        // Idempotency guard: filter duplicate shipment arrivals
        if (!processedShipmentIds.add(shipment.eventId())) {
            duplicateShipmentsFiltered.incrementAndGet();
            return;
        }

        double arrival = shipment.quantity();
        double newOnHand = state.onHandInventory() + arrival;
        double newPipeline = Math.max(0.0, state.pipelineInventory() - arrival);
        state = state.withOnHandInventory(newOnHand).withPipelineInventory(newPipeline);

        // Fulfill existing backorders if stock became available
        if (state.backorders() > 0.0 && downstreamCustomerId != null) {
            double backordersShipped = Math.min(newOnHand, state.backorders());
            if (backordersShipped > 0.0) {
                newOnHand -= backordersShipped;
                double remainingBackorders = state.backorders() - backordersShipped;
                state = state.withOnHandInventory(newOnHand).withBackorders(remainingBackorders);

                DomainEvent.ShipmentDispatched backorderDispatch = new DomainEvent.ShipmentDispatched(
                    UUID.randomUUID().toString(),
                    agentId,
                    downstreamCustomerId,
                    shipment.skuId(),
                    shipment.region(),
                    backordersShipped,
                    shipment.tick(),
                    Instant.now()
                );
                dispatchWithLeadTime(backorderDispatch);
            }
        }
    }

    private void handleDemand(double rawDemand, long tick, String skuId, String region, boolean isCustomerDemand) {
        double demand = chaosEngine.adjustDemand(agentId, tick, rawDemand);

        if (bwrTracker != null && isCustomerDemand && echelon == Echelon.RETAILER) {
            bwrTracker.recordDemand(agentId, tick, demand);
        }

        double totalDue = demand + state.backorders();
        double shipped = Math.min(state.onHandInventory(), totalDue);
        double remainingBackorders = totalDue - shipped;
        double updatedOnHand = state.onHandInventory() - shipped;

        state = state.withOnHandInventory(updatedOnHand).withBackorders(remainingBackorders);

        if (remainingBackorders > 0.0) {
            DomainEvent.StockoutOccurred stockout = new DomainEvent.StockoutOccurred(
                UUID.randomUUID().toString(),
                agentId,
                skuId,
                region,
                remainingBackorders,
                tick,
                Instant.now()
            );
            router.route(agentId, stockout);
        }

        if (shipped > 0.0 && downstreamCustomerId != null) {
            DomainEvent.ShipmentDispatched dispatch = new DomainEvent.ShipmentDispatched(
                UUID.randomUUID().toString(),
                agentId,
                downstreamCustomerId,
                skuId,
                region,
                shipped,
                tick,
                Instant.now()
            );
            dispatchWithLeadTime(dispatch);
        }

        ReplenishmentDecision decision = policy.computeReplenishment(state, demand);
        double orderQuantity = decision.orderQuantity();

        state = decision.nextState().withPipelineInventory(state.pipelineInventory() + orderQuantity);

        if (bwrTracker != null) {
            bwrTracker.recordOrder(echelon, agentId, tick, orderQuantity);
        }

        if (upstreamSupplierId != null) {
            DomainEvent.OrderPlaced orderPlaced = new DomainEvent.OrderPlaced(
                UUID.randomUUID().toString(),
                agentId,
                skuId,
                region,
                orderQuantity,
                tick,
                Instant.now()
            );
            router.route(upstreamSupplierId, orderPlaced);
        } else {
            DomainEvent.ShipmentDispatched factoryProduction = new DomainEvent.ShipmentDispatched(
                UUID.randomUUID().toString(),
                agentId,
                agentId,
                skuId,
                region,
                orderQuantity,
                tick,
                Instant.now()
            );
            dispatchWithLeadTime(factoryProduction);
        }
    }

    private void dispatchWithLeadTime(DomainEvent.ShipmentDispatched dispatch) {
        long effectiveLeadTime = chaosEngine.calculateLeadTime(agentId, leadTime);
        delayScheduler.scheduleArrival(dispatch, effectiveLeadTime);
        if (chaosEngine.shouldDuplicateShipment(dispatch)) {
            delayScheduler.scheduleArrival(dispatch, effectiveLeadTime);
        }
    }
}
