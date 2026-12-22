package org.orchestrator.controller.policy;

import org.orchestrator.controller.model.AgentState;

/**
 * Baseline Naive Order-Up-To Policy.
 * Formulation: O_t = max(0, D_t + (I* - I_t))
 * Where I* is target inventory and I_t is net inventory (on-hand minus backorders).
 */
public record NaiveOrderUpToPolicy(double targetInventory) implements ReplenishmentPolicy {

    public NaiveOrderUpToPolicy {
        if (targetInventory < 0.0) {
            throw new IllegalArgumentException("targetInventory cannot be negative: " + targetInventory);
        }
    }

    @Override
    public ReplenishmentDecision computeReplenishment(AgentState currentState, double incomingDemand) {
        double netInventory = currentState.netInventory();
        double order = Math.max(0.0, incomingDemand + (targetInventory - netInventory));
        AgentState nextState = currentState.withSmoothedDemand(incomingDemand);
        return new ReplenishmentDecision(order, nextState);
    }
}
