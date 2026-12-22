package org.orchestrator.telemetry.timescale;

import java.time.Instant;

/**
 * Immutable telemetry snapshot record mapped to TimescaleDB hypertable row.
 */
public record MetricSnapshotRecord(
    Instant time,
    long tick,
    String region,
    String skuId,
    String echelon,
    String policy,
    double demandQuantity,
    double orderQuantity,
    double onHandInventory,
    double pipelineInventory,
    double backorders,
    double bwrRatio,
    double orderVariance
) {}
