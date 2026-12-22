package org.orchestrator.controller.model;

public record AgentState(
    String agentId,
    double onHandInventory,
    double backorders,
    double pipelineInventory,
    double smoothedDemand
) {
    public AgentState {
        if (agentId == null || agentId.isBlank()) {
            throw new IllegalArgumentException("agentId cannot be null or blank");
        }
        if (onHandInventory < 0.0) {
            throw new IllegalArgumentException("onHandInventory cannot be negative: " + onHandInventory);
        }
        if (backorders < 0.0) {
            throw new IllegalArgumentException("backorders cannot be negative: " + backorders);
        }
        if (pipelineInventory < 0.0) {
            throw new IllegalArgumentException("pipelineInventory cannot be negative: " + pipelineInventory);
        }
        if (smoothedDemand < 0.0) {
            throw new IllegalArgumentException("smoothedDemand cannot be negative: " + smoothedDemand);
        }
    }

    public double netInventory() {
        return onHandInventory - backorders;
    }

    public AgentState withOnHandInventory(double newOnHand) {
        return new AgentState(agentId, newOnHand, backorders, pipelineInventory, smoothedDemand);
    }

    public AgentState withBackorders(double newBackorders) {
        return new AgentState(agentId, onHandInventory, newBackorders, pipelineInventory, smoothedDemand);
    }

    public AgentState withPipelineInventory(double newPipeline) {
        return new AgentState(agentId, onHandInventory, backorders, newPipeline, smoothedDemand);
    }

    public AgentState withSmoothedDemand(double newSmoothedDemand) {
        return new AgentState(agentId, onHandInventory, backorders, pipelineInventory, newSmoothedDemand);
    }
}
