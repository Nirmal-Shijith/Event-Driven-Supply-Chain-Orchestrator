package org.orchestrator.controller.policy;

import org.orchestrator.controller.model.AgentState;

/**
 * APIOBPCS: Automatic Pipeline, Inventory, and Order-Based Production Control System.
 *
 * Demand Smoothing (EWMA):
 *   D^_t = alpha * D_t + (1 - alpha) * D^_(t-1), where alpha in (0, 1].
 * Target Pipeline Stock:
 *   W* = D^_t * L, where W_t represents total inventory currently in transit.
 * Dampened Order Emission:
 *   O_t = max(0, D^_t + (I* - I_t) / T_i + (W* - W_t) / T_w)
 * where T_i >= 1.0 and T_w >= 1.0.
 */
public record ApiobpcsController(
    double targetInventory,
    double leadTime,
    double alpha,
    double ti,
    double tw
) implements ReplenishmentPolicy {

    public ApiobpcsController {
        if (targetInventory < 0.0) {
            throw new IllegalArgumentException("targetInventory cannot be negative: " + targetInventory);
        }
        if (leadTime < 0.0) {
            throw new IllegalArgumentException("leadTime cannot be negative: " + leadTime);
        }
        if (alpha <= 0.0 || alpha > 1.0) {
            throw new IllegalArgumentException("alpha must be in (0, 1]: " + alpha);
        }
        if (ti < 1.0) {
            throw new IllegalArgumentException("ti must be >= 1.0: " + ti);
        }
        if (tw < 1.0) {
            throw new IllegalArgumentException("tw must be >= 1.0: " + tw);
        }
    }

    @Override
    public ReplenishmentDecision computeReplenishment(AgentState currentState, double incomingDemand) {
        double prevSmoothed = currentState.smoothedDemand();
        double smoothedDemand = (prevSmoothed <= 0.0)
            ? incomingDemand
            : (alpha * incomingDemand + (1.0 - alpha) * prevSmoothed);

        double targetPipeline = smoothedDemand * leadTime;
        double netInventory = currentState.netInventory();
        double currentPipeline = currentState.pipelineInventory();

        double rawOrder = smoothedDemand
            + (targetInventory - netInventory) / ti
            + (targetPipeline - currentPipeline) / tw;

        double order = Math.max(0.0, rawOrder);
        AgentState nextState = currentState.withSmoothedDemand(smoothedDemand);
        return new ReplenishmentDecision(order, nextState);
    }
}
