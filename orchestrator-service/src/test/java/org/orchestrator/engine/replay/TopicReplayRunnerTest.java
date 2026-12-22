package org.orchestrator.engine.replay;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.controller.model.DomainEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

public class TopicReplayRunnerTest {

    @Test
    @DisplayName("TopicReplayRunner deterministic replay proves APIOBPCS BWR <= 1.0 and higher fill rate than Naive")
    void testDeterministicTopicReplay() {
        int totalTicks = 120;
        double baseDemand = 100.0;
        double targetInventory = 400.0;
        long leadTime = 2;

        List<DomainEvent.DemandObserved> demandEvents = new ArrayList<>();
        Instant start = Instant.now();
        for (int t = 0; t < totalTicks; t++) {
            // Transient demand pulse shock representing marketing promotional campaign
            double qty = (t >= 30 && t < 45) ? 150.0 : baseDemand;
            demandEvents.add(new DomainEvent.DemandObserved(
                UUID.randomUUID().toString(),
                "retailer-1",
                "SKU-1",
                "US-EAST",
                qty,
                t,
                start.plusSeconds(t)
            ));
        }

        ReplayComparisonReport report = TopicReplayRunner.replay(demandEvents, targetInventory, leadTime);

        assertNotNull(report);
        System.out.println("Deterministic Replay Report:");
        System.out.println(report.toMarkdownTable());

        // APIOBPCS Dampening Invariants
        assertTrue(report.apiobpcsMetrics().factoryBwr() <= 1.0,
            "APIOBPCS Factory BWR must be <= 1.0, got: " + report.apiobpcsMetrics().factoryBwr());
        assertTrue(report.naiveMetrics().factoryBwr() > 2.0,
            "Naive Factory BWR must be > 2.0, got: " + report.naiveMetrics().factoryBwr());

        // Fill rate and backorder comparison
        assertTrue(report.apiobpcsMetrics().customerFillRatePercent() >= report.naiveMetrics().customerFillRatePercent(),
            "APIOBPCS fill rate (" + report.apiobpcsMetrics().customerFillRatePercent() +
            "%) must be >= Naive fill rate (" + report.naiveMetrics().customerFillRatePercent() + "%)");

        assertTrue(report.apiobpcsMetrics().maxBackorderDepth() <= report.naiveMetrics().maxBackorderDepth(),
            "APIOBPCS max backorders must be <= Naive backorders");
    }
}
