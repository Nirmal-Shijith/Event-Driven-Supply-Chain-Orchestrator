package org.orchestrator.engine.telemetry;

import org.orchestrator.engine.model.Echelon;

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.DoubleAdder;

/**
 * In-memory sliding window Bullwhip Ratio (BWR) aggregation engine.
 * Computes BWR_k = Var(O_t^(k)) / Var(D_t).
 */
public class SlidingWindowBwrTracker {
    private final ConcurrentMap<Echelon, ConcurrentMap<Long, DoubleAdder>> aggregateOrders = new ConcurrentHashMap<>();
    private final ConcurrentMap<Long, DoubleAdder> aggregateDemand = new ConcurrentHashMap<>();
    private final ConcurrentMap<Echelon, ConcurrentMap<String, ConcurrentMap<Long, DoubleAdder>>> perAgentOrders = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, ConcurrentMap<Long, DoubleAdder>> perRetailerDemand = new ConcurrentHashMap<>();

    public void recordDemand(String agentId, long tick, double quantity) {
        aggregateDemand.computeIfAbsent(tick, k -> new DoubleAdder()).add(quantity);
        perRetailerDemand
            .computeIfAbsent(agentId, k -> new ConcurrentHashMap<>())
            .computeIfAbsent(tick, k -> new DoubleAdder())
            .add(quantity);
    }

    public void recordOrder(Echelon echelon, String agentId, long tick, double quantity) {
        aggregateOrders
            .computeIfAbsent(echelon, k -> new ConcurrentHashMap<>())
            .computeIfAbsent(tick, k -> new DoubleAdder())
            .add(quantity);

        perAgentOrders
            .computeIfAbsent(echelon, k -> new ConcurrentHashMap<>())
            .computeIfAbsent(agentId, k -> new ConcurrentHashMap<>())
            .computeIfAbsent(tick, k -> new DoubleAdder())
            .add(quantity);
    }

    public double computeBwr(Echelon echelon) {
        return computeAggregateBwr(echelon);
    }

    public double computeAggregateBwr(Echelon echelon) {
        double demandVar = computeAggregateDemandVariance();
        if (demandVar == 0.0) return 0.0;
        double orderVar = computeAggregateOrderVariance(echelon);
        return orderVar / demandVar;
    }

    public double computeAggregateDemandVariance() {
        if (aggregateDemand.size() < 2) return 0.0;
        double[] values = aggregateDemand.keySet().stream()
            .sorted()
            .mapToDouble(t -> aggregateDemand.get(t).sum())
            .toArray();
        return calculateVariance(values);
    }

    public double computeAggregateOrderVariance(Echelon echelon) {
        ConcurrentMap<Long, DoubleAdder> orders = aggregateOrders.get(echelon);
        if (orders == null || orders.size() < 2) return 0.0;
        double[] values = orders.keySet().stream()
            .sorted()
            .mapToDouble(t -> orders.get(t).sum())
            .toArray();
        return calculateVariance(values);
    }

    public int getRecordedTicks(Echelon echelon) {
        ConcurrentMap<Long, DoubleAdder> orders = aggregateOrders.get(echelon);
        return orders == null ? 0 : orders.size();
    }

    public boolean awaitRecordedTicks(Echelon echelon, int expectedTicks, long timeout, TimeUnit unit) {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            if (getRecordedTicks(echelon) >= expectedTicks) {
                return true;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return getRecordedTicks(echelon) >= expectedTicks;
    }

    public static double calculateVariance(double[] values) {
        if (values.length < 2) return 0.0;
        double mean = Arrays.stream(values).average().orElse(0.0);
        double sumSq = 0.0;
        for (double v : values) {
            double diff = v - mean;
            sumSq += diff * diff;
        }
        return sumSq / (values.length - 1);
    }
}
