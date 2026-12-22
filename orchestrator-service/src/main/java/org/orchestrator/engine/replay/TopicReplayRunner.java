package org.orchestrator.engine.replay;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.orchestrator.controller.model.AgentState;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.controller.policy.ApiobpcsController;
import org.orchestrator.controller.policy.NaiveOrderUpToPolicy;
import org.orchestrator.controller.policy.ReplenishmentDecision;
import org.orchestrator.controller.policy.ReplenishmentPolicy;
import org.orchestrator.engine.kafka.KafkaPartitionRouter;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.engine.telemetry.SlidingWindowBwrTracker;

import java.time.Duration;
import java.util.*;

/**
 * Historical Kafka topic replay runner consuming recorded demand events from offset 0
 * and replaying through isolated NaiveOrderUpToPolicy vs ApiobpcsController runs.
 */
public class TopicReplayRunner {

    /**
     * Consumes recorded demand events from Kafka partition 0 from beginning and executes replay.
     */
    public static ReplayComparisonReport replayFromKafka(
        Consumer<String, byte[]> consumer,
        String topic,
        int partition,
        double targetInventory,
        long leadTime,
        Duration pollTimeout
    ) {
        TopicPartition tp = new TopicPartition(topic, partition);
        consumer.assign(List.of(tp));
        consumer.seekToBeginning(List.of(tp));

        List<DomainEvent.DemandObserved> demandEvents = new ArrayList<>();
        boolean draining = true;
        while (draining) {
            ConsumerRecords<String, byte[]> records = consumer.poll(pollTimeout);
            if (records.isEmpty()) {
                draining = false;
            } else {
                for (ConsumerRecord<String, byte[]> record : records) {
                    DomainEvent event = KafkaPartitionRouter.deserializeRecord(record);
                    if (event instanceof DomainEvent.DemandObserved demand) {
                        demandEvents.add(demand);
                    }
                }
            }
        }
        return replay(demandEvents, targetInventory, leadTime);
    }

    /**
     * Replays the exact same sequence of demand events through isolated Naive and APIOBPCS supply chain runs.
     */
    public static ReplayComparisonReport replay(
        List<DomainEvent.DemandObserved> demandEvents,
        double targetInventory,
        long leadTime
    ) {
        if (demandEvents == null || demandEvents.isEmpty()) {
            throw new IllegalArgumentException("Cannot replay empty demand event stream");
        }

        NaiveOrderUpToPolicy naivePolicy = new NaiveOrderUpToPolicy(targetInventory);
        PolicyReplayMetrics naiveMetrics = simulatePolicy("NaiveOrderUpToPolicy", naivePolicy, demandEvents, targetInventory, leadTime);

        ApiobpcsController apiobpcsPolicy = new ApiobpcsController(targetInventory, leadTime, 0.1, 32.0, 2.0);
        PolicyReplayMetrics apiobpcsMetrics = simulatePolicy("ApiobpcsController", apiobpcsPolicy, demandEvents, targetInventory, leadTime);

        return new ReplayComparisonReport(naiveMetrics, apiobpcsMetrics);
    }

    @SuppressWarnings("unchecked")
    private static PolicyReplayMetrics simulatePolicy(
        String policyName,
        ReplenishmentPolicy policy,
        List<DomainEvent.DemandObserved> demandEvents,
        double targetInventory,
        long leadTime
    ) {
        int echelons = 4;
        Echelon[] echelonEnum = {Echelon.RETAILER, Echelon.WHOLESALER, Echelon.DISTRIBUTOR, Echelon.FACTORY};

        double initialDemand = demandEvents.get(0).quantity();
        double initialPipeline = initialDemand * leadTime;

        AgentState[] states = new AgentState[echelons];
        Map<Long, Double>[] shipmentsInTransit = new Map[echelons];

        Map<Echelon, List<Double>> ordersByEchelon = new EnumMap<>(Echelon.class);
        double[] customerDemands = new double[demandEvents.size()];

        for (int i = 0; i < echelons; i++) {
            states[i] = new AgentState(echelonEnum[i].name().toLowerCase(), targetInventory, 0.0, initialPipeline, initialDemand);
            shipmentsInTransit[i] = new HashMap<>();
            ordersByEchelon.put(echelonEnum[i], new ArrayList<>(demandEvents.size()));

            for (long l = 0; l < leadTime; l++) {
                shipmentsInTransit[i].put(l, initialDemand);
            }
        }

        double totalDemand = 0.0;
        double totalShipped = 0.0;
        double maxBackorders = 0.0;
        double[] currentEchelonDemand = new double[echelons];

        for (int t = 0; t < demandEvents.size(); t++) {
            double customerD = demandEvents.get(t).quantity();
            customerDemands[t] = customerD;
            currentEchelonDemand[0] = customerD;

            for (int i = 0; i < echelons; i++) {
                double demand = currentEchelonDemand[i];
                AgentState state = states[i];

                double arrival = shipmentsInTransit[i].getOrDefault((long) t, 0.0);
                double newOnHand = state.onHandInventory() + arrival;

                double totalDue = demand + state.backorders();
                double shipped = Math.min(newOnHand, totalDue);
                double remainingBackorders = totalDue - shipped;
                double updatedOnHand = newOnHand - shipped;

                AgentState stateBeforeOrder = state
                    .withOnHandInventory(updatedOnHand)
                    .withBackorders(remainingBackorders);

                if (i == 0) {
                    totalDemand += demand;
                    totalShipped += shipped;
                    maxBackorders = Math.max(maxBackorders, remainingBackorders);
                }

                if (i > 0) {
                    shipmentsInTransit[i - 1].merge((long) t + leadTime, shipped, Double::sum);
                }

                ReplenishmentDecision decision = policy.computeReplenishment(stateBeforeOrder, demand);
                double orderPlaced = decision.orderQuantity();
                ordersByEchelon.get(echelonEnum[i]).add(orderPlaced);

                double updatedPipeline = Math.max(0.0, state.pipelineInventory() - arrival + orderPlaced);
                states[i] = decision.nextState().withPipelineInventory(updatedPipeline);

                if (i < echelons - 1) {
                    currentEchelonDemand[i + 1] = orderPlaced;
                } else {
                    shipmentsInTransit[i].merge((long) t + leadTime, orderPlaced, Double::sum);
                }
            }
        }

        double demandVar = SlidingWindowBwrTracker.calculateVariance(customerDemands);
        Map<Echelon, Double> bwrMap = new EnumMap<>(Echelon.class);
        for (Echelon e : Echelon.values()) {
            double[] orders = ordersByEchelon.get(e).stream().mapToDouble(Double::doubleValue).toArray();
            double orderVar = SlidingWindowBwrTracker.calculateVariance(orders);
            bwrMap.put(e, demandVar > 0.0 ? orderVar / demandVar : 0.0);
        }

        double[] factoryOrders = ordersByEchelon.get(Echelon.FACTORY).stream().mapToDouble(Double::doubleValue).toArray();
        double factoryOrderVar = SlidingWindowBwrTracker.calculateVariance(factoryOrders);
        double fillRate = totalDemand > 0.0 ? (totalShipped / totalDemand) * 100.0 : 100.0;

        return new PolicyReplayMetrics(
            policyName,
            bwrMap,
            fillRate,
            maxBackorders,
            factoryOrderVar,
            demandVar,
            totalDemand,
            totalShipped,
            demandEvents.size()
        );
    }
}
