package org.orchestrator.engine;

import org.orchestrator.controller.model.AgentState;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.controller.policy.ReplenishmentPolicy;
import org.orchestrator.engine.agent.SupplyChainAgent;
import org.orchestrator.engine.chaos.ChaosFaultEngine;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.engine.router.InMemoryEventRouter;
import org.orchestrator.engine.scheduler.TransitDelayScheduler;
import org.orchestrator.engine.telemetry.SlidingWindowBwrTracker;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;

/**
 * Concurrent simulation engine orchestrating thousands of SupplyChainAgents on configurable thread models.
 */
public class SimulationEngine implements AutoCloseable {
    private final ExecutorService executor;
    private final boolean ownsExecutor;
    private final InMemoryEventRouter router;
    private final TransitDelayScheduler scheduler;
    private final SlidingWindowBwrTracker tracker;
    private final ChaosFaultEngine chaosEngine;
    private final List<SupplyChainAgent> agents = new CopyOnWriteArrayList<>();
    private final List<String> retailerIds = new CopyOnWriteArrayList<>();
    private volatile boolean running = false;

    public SimulationEngine(long tickDurationMs) {
        this(tickDurationMs, Executors.newVirtualThreadPerTaskExecutor(), ChaosFaultEngine.disabled(), true);
    }

    public SimulationEngine(long tickDurationMs, ChaosFaultEngine chaosEngine) {
        this(tickDurationMs, Executors.newVirtualThreadPerTaskExecutor(), chaosEngine, true);
    }

    public SimulationEngine(long tickDurationMs, ExecutorService executor, ChaosFaultEngine chaosEngine) {
        this(tickDurationMs, executor, chaosEngine, false);
    }

    private SimulationEngine(long tickDurationMs, ExecutorService executor, ChaosFaultEngine chaosEngine, boolean ownsExecutor) {
        this.router = new InMemoryEventRouter();
        this.scheduler = new TransitDelayScheduler(router, tickDurationMs);
        this.tracker = new SlidingWindowBwrTracker();
        this.executor = executor;
        this.chaosEngine = (chaosEngine != null) ? chaosEngine : ChaosFaultEngine.disabled();
        this.ownsExecutor = ownsExecutor;
    }

    public InMemoryEventRouter getRouter() { return router; }
    public TransitDelayScheduler getScheduler() { return scheduler; }
    public SlidingWindowBwrTracker getTracker() { return tracker; }
    public ChaosFaultEngine getChaosEngine() { return chaosEngine; }
    public List<SupplyChainAgent> getAgents() { return agents; }

    public void registerAgent(SupplyChainAgent agent) {
        agents.add(agent);
        router.registerAgent(agent);
        if (agent.echelon() == Echelon.RETAILER) {
            retailerIds.add(agent.agentId());
        }
    }

    public void registerFourEchelonChain(
        String chainId,
        ReplenishmentPolicy policy,
        double targetInventory,
        double initialDemand,
        long leadTime,
        int mailboxCapacity
    ) {
        registerFourEchelonChain(chainId, policy, targetInventory, initialDemand, leadTime, mailboxCapacity, chaosEngine);
    }

    public void registerFourEchelonChain(
        String chainId,
        ReplenishmentPolicy policy,
        double targetInventory,
        double initialDemand,
        long leadTime,
        int mailboxCapacity,
        ChaosFaultEngine customChaos
    ) {
        String retailerId = "retailer-" + chainId;
        String wholesalerId = "wholesaler-" + chainId;
        String distributorId = "distributor-" + chainId;
        String factoryId = "factory-" + chainId;

        double initialPipeline = initialDemand * leadTime;

        AgentState rState = new AgentState(retailerId, targetInventory, 0.0, initialPipeline, initialDemand);
        AgentState wState = new AgentState(wholesalerId, targetInventory, 0.0, initialPipeline, initialDemand);
        AgentState dState = new AgentState(distributorId, targetInventory, 0.0, initialPipeline, initialDemand);
        AgentState fState = new AgentState(factoryId, targetInventory, 0.0, initialPipeline, initialDemand);

        SupplyChainAgent retailer = new SupplyChainAgent(
            retailerId, Echelon.RETAILER, rState, policy, wholesalerId, null,
            leadTime, mailboxCapacity, router, scheduler, tracker, customChaos
        );
        SupplyChainAgent wholesaler = new SupplyChainAgent(
            wholesalerId, Echelon.WHOLESALER, wState, policy, distributorId, retailerId,
            leadTime, mailboxCapacity, router, scheduler, tracker, customChaos
        );
        SupplyChainAgent distributor = new SupplyChainAgent(
            distributorId, Echelon.DISTRIBUTOR, dState, policy, factoryId, wholesalerId,
            leadTime, mailboxCapacity, router, scheduler, tracker, customChaos
        );
        SupplyChainAgent factory = new SupplyChainAgent(
            factoryId, Echelon.FACTORY, fState, policy, null, distributorId,
            leadTime, mailboxCapacity, router, scheduler, tracker, customChaos
        );

        registerAgent(retailer);
        registerAgent(wholesaler);
        registerAgent(distributor);
        registerAgent(factory);

        // Pre-seed pipeline arrivals during lead-time warmup (ticks 0 .. leadTime - 1)
        for (long l = 0; l < leadTime; l++) {
            scheduler.scheduleArrival(new DomainEvent.ShipmentDispatched(
                UUID.randomUUID().toString(), wholesalerId, retailerId, "SKU-1", "GLOBAL", initialDemand, l, Instant.now()
            ), l);
            scheduler.scheduleArrival(new DomainEvent.ShipmentDispatched(
                UUID.randomUUID().toString(), distributorId, wholesalerId, "SKU-1", "GLOBAL", initialDemand, l, Instant.now()
            ), l);
            scheduler.scheduleArrival(new DomainEvent.ShipmentDispatched(
                UUID.randomUUID().toString(), factoryId, distributorId, "SKU-1", "GLOBAL", initialDemand, l, Instant.now()
            ), l);
            scheduler.scheduleArrival(new DomainEvent.ShipmentDispatched(
                UUID.randomUUID().toString(), factoryId, factoryId, "SKU-1", "GLOBAL", initialDemand, l, Instant.now()
            ), l);
        }
    }

    public void start() {
        if (running) return;
        running = true;
        for (SupplyChainAgent agent : agents) {
            executor.submit(agent);
        }
    }

    public void driveCustomerDemand(double quantity, long tick) {
        for (String retailerId : retailerIds) {
            DomainEvent.DemandObserved demand = new DomainEvent.DemandObserved(
                UUID.randomUUID().toString(),
                retailerId,
                "SKU-1",
                "GLOBAL",
                quantity,
                tick,
                Instant.now()
            );
            router.route(retailerId, demand);
        }
    }

    public void driveStepShock(int totalTicks, int shockTick, double baseDemand, double shockDemand, long tickDelayMs) {
        for (int t = 0; t < totalTicks; t++) {
            double demand = (t < shockTick) ? baseDemand : shockDemand;
            driveCustomerDemand(demand, t);
            try {
                Thread.sleep(tickDelayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    public boolean awaitRecordedTicks(Echelon echelon, int expectedTicks, long timeout, TimeUnit unit) {
        return tracker.awaitRecordedTicks(echelon, expectedTicks, timeout, unit);
    }

    public long getDroppedMessageCount() {
        return router.getDroppedMessageCount();
    }

    public long getProcessedEventCount() {
        long count = 0;
        for (SupplyChainAgent agent : agents) {
            count += agent.getProcessedEventCount();
        }
        return count;
    }

    public double computeBwr(Echelon echelon) {
        return tracker.computeBwr(echelon);
    }

    public void stop() {
        running = false;
        for (SupplyChainAgent agent : agents) {
            agent.stop();
        }
        scheduler.close();
        if (ownsExecutor) {
            executor.shutdownNow();
        }
    }

    @Override
    public void close() {
        stop();
    }
}
