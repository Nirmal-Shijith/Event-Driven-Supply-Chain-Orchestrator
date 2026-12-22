package org.orchestrator.controller;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.controller.model.AgentState;
import org.orchestrator.controller.policy.ApiobpcsController;
import org.orchestrator.controller.policy.NaiveOrderUpToPolicy;
import org.orchestrator.controller.policy.ReplenishmentDecision;
import org.orchestrator.controller.policy.ReplenishmentPolicy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Deterministic multi-echelon supply chain simulation verifying Bullwhip dampening.
 * Network topology: Customer -> Retailer (0) -> Wholesaler (1) -> Distributor (2) -> Factory (3).
 */
public class FourEchelonSupplyChainTest {

    private static final int SIMULATION_TICKS = 120;
    private static final int SHOCK_TICK = 30;
    private static final double BASE_DEMAND = 100.0;
    private static final double SHOCKED_DEMAND = 200.0;
    private static final int LEAD_TIME = 2;
    private static final double TARGET_INVENTORY = 400.0;

    public record SimulationResult(double bwr, double orderVariance, double demandVariance) {}

    @Test
    @DisplayName("Verify APIOBPCS achieves BWR <= 1.0 while Naive yields BWR > 2.0 under step shock")
    void testBullwhipRatioComparison() {
        double[] customerDemand = generateStepDemand();

        SimulationResult naiveResult = runSimulation(echelon -> new NaiveOrderUpToPolicy(TARGET_INVENTORY), customerDemand, BASE_DEMAND);
        SimulationResult apiobpcsResult = runSimulation(
            echelon -> new ApiobpcsController(
                TARGET_INVENTORY,
                LEAD_TIME,
                0.1,  // alpha
                32.0, // T_i
                2.0   // T_w
            ),
            customerDemand,
            BASE_DEMAND
        );

        System.out.printf("Step Shock Results: Naive BWR = %.4f | APIOBPCS BWR = %.4f%n", naiveResult.bwr(), apiobpcsResult.bwr());

        assertTrue(naiveResult.bwr() > 2.0, "Naive policy must amplify demand (BWR > 2.0), got: " + naiveResult.bwr());
        assertTrue(apiobpcsResult.bwr() <= 1.0, "APIOBPCS must dampen demand oscillations (BWR <= 1.0), got: " + apiobpcsResult.bwr());
    }

    @Test
    @DisplayName("Verify APIOBPCS dampens factory-echelon order variance relative to Naive under oscillating demand")
    void testOscillatingDemandDampening() {
        double baseDemand = 150.0;
        double amplitude = 50.0;
        double period = 20.0;
        double targetInventory = 600.0;

        double[] oscillatingDemand = new double[SIMULATION_TICKS];
        for (int t = 0; t < SIMULATION_TICKS; t++) {
            oscillatingDemand[t] = baseDemand + amplitude * Math.sin(2.0 * Math.PI * t / period);
        }

        SimulationResult naiveResult = runSimulation(
            echelon -> new NaiveOrderUpToPolicy(targetInventory),
            oscillatingDemand,
            baseDemand
        );

        SimulationResult apiobpcsResult = runSimulation(
            echelon -> new ApiobpcsController(
                targetInventory,
                LEAD_TIME,
                0.1,
                32.0,
                2.0
            ),
            oscillatingDemand,
            baseDemand
        );

        System.out.printf("Oscillating Results: Naive Order Var = %.2f (BWR=%.4f) | APIOBPCS Order Var = %.2f (BWR=%.4f)%n",
            naiveResult.orderVariance(), naiveResult.bwr(),
            apiobpcsResult.orderVariance(), apiobpcsResult.bwr()
        );

        assertTrue(
            apiobpcsResult.orderVariance() < naiveResult.orderVariance(),
            String.format("APIOBPCS order variance (%.2f) must be strictly lower than Naive order variance (%.2f)",
                apiobpcsResult.orderVariance(), naiveResult.orderVariance())
        );
        assertTrue(
            apiobpcsResult.bwr() <= 1.0,
            String.format("APIOBPCS BWR (%.4f) must achieve <= 1.0 under periodic oscillation", apiobpcsResult.bwr())
        );
        assertTrue(
            naiveResult.bwr() > 2.0,
            String.format("Naive BWR (%.4f) must amplify under periodic oscillation (> 2.0)", naiveResult.bwr())
        );
    }

    private double[] generateStepDemand() {
        double[] demand = new double[SIMULATION_TICKS];
        for (int t = 0; t < SIMULATION_TICKS; t++) {
            demand[t] = (t < SHOCK_TICK) ? BASE_DEMAND : SHOCKED_DEMAND;
        }
        return demand;
    }

    @FunctionalInterface
    interface PolicyFactory {
        ReplenishmentPolicy create(int echelonIndex);
    }

    private SimulationResult runSimulation(PolicyFactory policyFactory, double[] customerDemand, double initialDemand) {
        int echelons = 4; // 0: Retailer, 1: Wholesaler, 2: Distributor, 3: Factory
        ReplenishmentPolicy[] policies = new ReplenishmentPolicy[echelons];
        AgentState[] states = new AgentState[echelons];

        double[][] shipmentsInTransit = new double[echelons][SIMULATION_TICKS + LEAD_TIME + 10];
        double[] factoryReplenishmentInTransit = new double[SIMULATION_TICKS + LEAD_TIME + 10];

        String[] names = {"Retailer", "Wholesaler", "Distributor", "Factory"};
        for (int i = 0; i < echelons; i++) {
            policies[i] = policyFactory.create(i);
            double initialPipeline = initialDemand * LEAD_TIME;
            states[i] = new AgentState(names[i], TARGET_INVENTORY, 0.0, initialPipeline, initialDemand);

            for (int l = 0; l < LEAD_TIME; l++) {
                if (i == 3) {
                    factoryReplenishmentInTransit[l] = initialDemand;
                } else {
                    shipmentsInTransit[i][l] = initialDemand;
                }
            }
        }

        List<Double> factoryOrders = new ArrayList<>();
        double[] currentEchelonDemand = new double[echelons];

        for (int t = 0; t < SIMULATION_TICKS; t++) {
            currentEchelonDemand[0] = customerDemand[t];

            for (int i = 0; i < echelons; i++) {
                double demand = currentEchelonDemand[i];
                AgentState state = states[i];

                // 1. In-transit arrivals
                double arrival = (i == 3) ? factoryReplenishmentInTransit[t] : shipmentsInTransit[i][t];
                double newOnHand = state.onHandInventory() + arrival;

                // 2. Fulfill demand
                double totalDue = demand + state.backorders();
                double shipped = Math.min(newOnHand, totalDue);
                double remainingBackorders = totalDue - shipped;
                double updatedOnHand = newOnHand - shipped;

                AgentState stateBeforeOrder = state
                    .withOnHandInventory(updatedOnHand)
                    .withBackorders(remainingBackorders);

                // 3. Dispatch downstream
                if (i > 0) {
                    int downstream = i - 1;
                    shipmentsInTransit[downstream][t + LEAD_TIME] += shipped;
                }

                // 4. Replenishment decision
                ReplenishmentDecision decision = policies[i].computeReplenishment(stateBeforeOrder, demand);
                double orderPlaced = decision.orderQuantity();

                // 5. Update pipeline
                double updatedPipeline = Math.max(0.0, state.pipelineInventory() - arrival + orderPlaced);
                states[i] = decision.nextState().withPipelineInventory(updatedPipeline);

                if (i < echelons - 1) {
                    currentEchelonDemand[i + 1] = orderPlaced;
                } else {
                    factoryOrders.add(orderPlaced);
                    factoryReplenishmentInTransit[t + LEAD_TIME] += orderPlaced;
                }
            }
        }

        double demandVariance = calculateVariance(customerDemand);
        double factoryOrderVariance = calculateVariance(factoryOrders.stream().mapToDouble(Double::doubleValue).toArray());

        return new SimulationResult(factoryOrderVariance / demandVariance, factoryOrderVariance, demandVariance);
    }

    private static double calculateVariance(double[] values) {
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
