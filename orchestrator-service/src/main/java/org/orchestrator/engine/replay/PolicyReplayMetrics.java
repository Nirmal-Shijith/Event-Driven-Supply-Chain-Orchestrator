package org.orchestrator.engine.replay;

import org.orchestrator.engine.model.Echelon;

import java.util.Map;

/**
 * Immutable replay metrics produced by an isolated controller evaluation over a recorded event stream.
 */
public record PolicyReplayMetrics(
    String policyName,
    Map<Echelon, Double> bwrByEchelon,
    double customerFillRatePercent,
    double maxBackorderDepth,
    double factoryOrderVariance,
    double customerDemandVariance,
    double totalDemand,
    double totalShipped,
    int totalTicks
) {
    public double factoryBwr() {
        return bwrByEchelon.getOrDefault(Echelon.FACTORY, 0.0);
    }

    public double retailerBwr() {
        return bwrByEchelon.getOrDefault(Echelon.RETAILER, 0.0);
    }
}
