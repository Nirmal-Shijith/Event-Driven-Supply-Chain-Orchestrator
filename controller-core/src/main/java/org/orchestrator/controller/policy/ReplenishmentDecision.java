package org.orchestrator.controller.policy;

import org.orchestrator.controller.model.AgentState;

public record ReplenishmentDecision(
    double orderQuantity,
    AgentState nextState
) {
    public ReplenishmentDecision {
        if (orderQuantity < 0.0) {
            throw new IllegalArgumentException("orderQuantity cannot be negative: " + orderQuantity);
        }
        if (nextState == null) {
            throw new IllegalArgumentException("nextState cannot be null");
        }
    }
}
