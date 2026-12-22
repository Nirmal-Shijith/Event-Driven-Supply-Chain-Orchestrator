package org.orchestrator.controller.policy;

import org.orchestrator.controller.model.AgentState;

public interface ReplenishmentPolicy {

    ReplenishmentDecision computeReplenishment(AgentState currentState, double incomingDemand);

    default double calculateOrder(AgentState currentState, double incomingDemand) {
        return computeReplenishment(currentState, incomingDemand).orderQuantity();
    }
}
