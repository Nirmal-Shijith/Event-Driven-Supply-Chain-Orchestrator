# ADR 001: Composite Kafka Partitioning via region:skuId

## Status
Accepted

## Context
- High-throughput multi-echelon supply chain events (`DemandObserved`, `OrderPlaced`, `ShipmentDispatched`, `StockoutOccurred`) require deterministic causal ordering.
- Per-SKU inventory state transitions ($I_t = I_{t-1} + S_t - D_t$) are non-commutative: out-of-order execution produces negative inventory, false stockouts, or backorder corruption.
- Global single-partitioning degrades throughput ($O(1)$ consumer concurrency bottleneck). Random/round-robin partitioning violates FIFO causal ordering across dependent replenishment decisions.

## Decision
- Enforce composite partition key format: `${region}:${skuId}` (e.g., `US-EAST:SKU-4029`).
- Wire Kafka producers with murmur2 default partitioner hashed over `${region}:${skuId}`.
- Isolate independent SKU/regional pipelines across Kafka topic partitions ($N$ partitions, $M$ platform router consumer threads).

## Technical Consequences & Guarantees
- **Causal FIFO**: All events mutating state for a specific `(region, skuId)` pair land on exactly one partition $\to$ total ordering guaranteed per SKU.
- **Horizontal Scalability**: Disjoint `(region, skuId)` pairs distribute uniformly across partition space $\to$ independent actor event processing without cross-partition synchronization.
- **Failover Boundary**: Partition rebalancing affects only isolated regional SKU subsets; unaffected SKU actors continue processing uninterrupted.
