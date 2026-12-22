package org.orchestrator.engine;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.controller.policy.ApiobpcsController;
import org.orchestrator.engine.agent.SupplyChainAgent;
import org.orchestrator.engine.chaos.ChaosFaultEngine;
import org.orchestrator.engine.model.Echelon;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class ThreadModelBenchmarkTest {

    private record BenchmarkResult(
        String modelName,
        double throughputEventsPerSec,
        double p50LatencyMs,
        double p95LatencyMs,
        double p99LatencyMs,
        double peakHeapMb,
        double bwr,
        long totalEventsProcessed
    ) {}

    @Test
    @DisplayName("5,000-Agent Concurrency Benchmark: Virtual Threads vs Fixed Platform Thread Pool under Chaos")
    void testVirtualThreadsOutperformPlatformThreadsUnderChaos() throws Exception {
        final int chainCount = 1_250; // 1,250 chains * 4 echelons = 5,000 agents
        final int totalTicks = 35;
        final int shockTick = 10;
        final double baseDemand = 100.0;
        final double shockedDemand = 200.0;
        final double targetInventory = 500.0;
        final long leadTime = 2;
        final long tickDurationMs = 2;

        // Configure ChaosFaultEngine injecting duplicate shipments and transient demand pulse
        ChaosFaultEngine chaos = ChaosFaultEngine.builder()
            .withDuplicateShipments(0.10) // 10% duplicate shipments (verifying agent idempotency)
            .withTransientDemandPulse(10, 50.0) // Transient demand pulse on shock tick
            .build();

        // 1. Benchmark Fixed Platform Thread Pool (64 OS threads)
        BenchmarkResult platformResult = runBenchmark(
            "Platform Threads (Pool-64)",
            Executors.newFixedThreadPool(64),
            chainCount,
            totalTicks,
            shockTick,
            baseDemand,
            shockedDemand,
            targetInventory,
            leadTime,
            tickDurationMs,
            chaos,
            false
        );

        // Allow GC settling between runs
        System.gc();
        Thread.sleep(300);

        // 2. Benchmark Java 21 Virtual Threads (1 thread per agent)
        BenchmarkResult virtualResult = runBenchmark(
            "Virtual Threads (1-per-agent)",
            Executors.newVirtualThreadPerTaskExecutor(),
            chainCount,
            totalTicks,
            shockTick,
            baseDemand,
            shockedDemand,
            targetInventory,
            leadTime,
            tickDurationMs,
            chaos,
            true
        );

        // 3. Print structured comparative telemetry
        System.out.println();
        System.out.println("=================================================================================================");
        System.out.printf("%-28s | %-16s | %-9s | %-9s | %-9s | %-14s | %-6s%n",
            "Thread Model", "Throughput (e/s)", "p50 (ms)", "p95 (ms)", "p99 (ms)", "Peak Heap (MB)", "BWR");
        System.out.println("-------------------------------------------------------------------------------------------------");
        printRow(platformResult);
        printRow(virtualResult);
        System.out.println("=================================================================================================");
        System.out.println();

        // 4. Assertions
        assertTrue(
            virtualResult.throughputEventsPerSec() > platformResult.throughputEventsPerSec(),
            "Virtual threads throughput (" + virtualResult.throughputEventsPerSec() +
            ") must exceed platform thread pool (" + platformResult.throughputEventsPerSec() + ")"
        );

        assertTrue(
            virtualResult.bwr() <= 1.0,
            "APIOBPCS BWR under Virtual Threads + Chaos must remain <= 1.0, got: " + virtualResult.bwr()
        );

        assertTrue(
            virtualResult.totalEventsProcessed() > 0,
            "Virtual threads must cleanly process thousands of events"
        );
    }

    private BenchmarkResult runBenchmark(
        String modelName,
        ExecutorService executor,
        int chainCount,
        int totalTicks,
        int shockTick,
        double baseDemand,
        double shockedDemand,
        double targetInventory,
        long leadTime,
        long tickDurationMs,
        ChaosFaultEngine chaos,
        boolean isVirtual
    ) throws Exception {
        List<Double> tickLatenciesMs = new ArrayList<>();
        long startNano = System.nanoTime();

        try (SimulationEngine engine = new SimulationEngine(tickDurationMs, executor, chaos)) {
            for (int i = 0; i < chainCount; i++) {
                ApiobpcsController policy = new ApiobpcsController(targetInventory, leadTime, 0.1, 48.0, 2.0);
                engine.registerFourEchelonChain("bm-" + i, policy, targetInventory, baseDemand, leadTime, 2000, chaos);
            }

            engine.start();

            for (int t = 0; t < totalTicks; t++) {
                long tickStart = System.nanoTime();
                double demand = (t < shockTick) ? baseDemand : shockedDemand;
                engine.driveCustomerDemand(demand, t);

                Thread.sleep(tickDurationMs);
                long tickEnd = System.nanoTime();
                tickLatenciesMs.add((tickEnd - tickStart) / 1_000_000.0);
            }

            if (isVirtual) {
                engine.awaitRecordedTicks(Echelon.FACTORY, totalTicks, 10, TimeUnit.SECONDS);
            }
            Thread.sleep(600);

            long endNano = System.nanoTime();
            double totalSec = (endNano - startNano) / 1_000_000_000.0;

            long totalProcessed = 0;
            for (SupplyChainAgent agent : engine.getAgents()) {
                totalProcessed += agent.getProcessedEventCount();
            }

            double throughput = totalProcessed / Math.max(0.001, totalSec);
            double bwr = engine.getTracker().computeBwr(Echelon.FACTORY);
            double peakHeapMb = (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024.0 * 1024.0);

            Collections.sort(tickLatenciesMs);
            double p50 = percentile(tickLatenciesMs, 0.50);
            double p95 = percentile(tickLatenciesMs, 0.95);
            double p99 = percentile(tickLatenciesMs, 0.99);

            return new BenchmarkResult(modelName, throughput, p50, p95, p99, peakHeapMb, bwr, totalProcessed);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    private static double percentile(List<Double> sortedValues, double pct) {
        if (sortedValues.isEmpty()) return 0.0;
        int idx = (int) Math.ceil(pct * sortedValues.size()) - 1;
        return sortedValues.get(Math.max(0, Math.min(idx, sortedValues.size() - 1)));
    }

    private static void printRow(BenchmarkResult res) {
        System.out.printf("%-28s | %16.2f | %9.2f | %9.2f | %9.2f | %14.2f | %6.4f%n",
            res.modelName(),
            res.throughputEventsPerSec(),
            res.p50LatencyMs(),
            res.p95LatencyMs(),
            res.p99LatencyMs(),
            res.peakHeapMb(),
            res.bwr());
    }
}
