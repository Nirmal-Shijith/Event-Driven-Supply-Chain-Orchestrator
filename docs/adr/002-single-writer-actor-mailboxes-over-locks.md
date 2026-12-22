# ADR 002: Single-Writer Actor Mailboxes & Virtual Threads over Shared-State Locks

## Status
Accepted

## Context
- 5,000+ concurrent supply chain agents running on standard JVM thread pools (`Executors.newFixedThreadPool`) face severe thread starvation: 64 OS carrier threads cannot concurrently service 5,000 blocking event loops.
- Traditional multi-threading using `synchronized` blocks or `ReentrantLock` causes Java 21 Virtual Thread carrier-thread pinning when blocking inside synchronized monitors, stalling OS carrier threads.
- `KafkaConsumer` is strictly non-thread-safe: sharing instances across virtual threads triggers `ConcurrentModificationException` or memory corruption.

## Decision
- **Decoupled Ingestion & Execution**:
  - Dedicated Platform Threads run `KafkaPartitionRouter` poll loops ($N$ OS threads dedicated to network I/O and Avro deserialization).
  - Uncontended Virtual Threads execute `SupplyChainAgent` actor loops (`Executors.newVirtualThreadPerTaskExecutor()`).
- **Single-Writer Actor Confinement**:
  - Each agent owns an isolated, bounded `ArrayBlockingQueue<DomainEvent>` mailbox.
  - Zero `synchronized` blocks in the execution path.
  - Agent state (`AgentState`) is mutated strictly by its designated virtual thread $\to$ zero lock contention, zero carrier pinning.
- **Lock-Free Deduplication**:
  - In-memory bounded LRU set (`LinkedHashMap`) tracks `eventId` per agent for idempotency without cross-thread locking.

## Technical Consequences & Guarantees
- **Carrier Thread Efficiency**: Virtual threads unmount from carrier threads during `mailbox.poll()` $\to$ 5,000+ agents run concurrently on minimal OS carrier threads (1-2 MB total carrier stack footprint).
- **Zero Pinning**: Execution path passes `-Djdk.tracePinnedThreads=short` with zero warnings.
- **Deterministic Backpressure**: Bounded mailboxes shed or DLQ overflow without blocking Kafka consumer poll threads.
