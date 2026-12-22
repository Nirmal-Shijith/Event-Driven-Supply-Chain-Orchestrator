package org.orchestrator.engine.router;

import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.engine.agent.SupplyChainAgent;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Non-blocking in-memory event router with bounded backpressure handling.
 */
public class InMemoryEventRouter {
    private final ConcurrentMap<String, SupplyChainAgent> agents = new ConcurrentHashMap<>();
    private final AtomicLong droppedMessages = new AtomicLong(0);
    private final AtomicLong routedMessages = new AtomicLong(0);
    private final long defaultTimeoutMs;

    public InMemoryEventRouter() {
        this(1000);
    }

    public InMemoryEventRouter(long defaultTimeoutMs) {
        this.defaultTimeoutMs = defaultTimeoutMs;
    }

    public void registerAgent(SupplyChainAgent agent) {
        agents.put(agent.agentId(), agent);
    }

    public void unregisterAgent(String agentId) {
        agents.remove(agentId);
    }

    public SupplyChainAgent getAgent(String agentId) {
        return agents.get(agentId);
    }

    public boolean route(String targetAgentId, DomainEvent event) {
        return route(targetAgentId, event, defaultTimeoutMs, TimeUnit.MILLISECONDS);
    }

    public boolean route(String targetAgentId, DomainEvent event, long timeout, TimeUnit unit) {
        SupplyChainAgent agent = agents.get(targetAgentId);
        if (agent == null) {
            droppedMessages.incrementAndGet();
            return false;
        }

        try {
            boolean accepted = agent.mailbox().offer(event, timeout, unit);
            if (accepted) {
                routedMessages.incrementAndGet();
                return true;
            } else {
                droppedMessages.incrementAndGet();
                return false;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            droppedMessages.incrementAndGet();
            return false;
        }
    }

    public boolean route(DomainEvent event) {
        String targetId = resolveTargetId(event);
        return targetId != null && route(targetId, event);
    }

    public long getDroppedMessageCount() {
        return droppedMessages.get();
    }

    public long getRoutedMessageCount() {
        return routedMessages.get();
    }

    private String resolveTargetId(DomainEvent event) {
        return switch (event) {
            case DomainEvent.DemandObserved d -> d.agentId();
            case DomainEvent.OrderPlaced o -> o.agentId();
            case DomainEvent.ShipmentDispatched s -> s.receiverId();
            case DomainEvent.StockoutOccurred st -> st.agentId();
        };
    }
}
