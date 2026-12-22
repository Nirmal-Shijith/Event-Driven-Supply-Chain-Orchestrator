# Autonomous Supply Chain Orchestrator

**Preventing retail-to-factory panic ordering in real time — built with 5,000 concurrent Java 21 Virtual Thread agents.**

![Java 21](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Gradle](https://img.shields.io/badge/Gradle-8.10-blue?logo=gradle)
![Kafka / Redpanda](https://img.shields.io/badge/Streaming-Kafka%20%2F%20Redpanda-black)
![Observability](https://img.shields.io/badge/Observability-Prometheus%20%2B%20Grafana-F46800)
![TimescaleDB](https://img.shields.io/badge/Storage-TimescaleDB-FDB515)

An event-driven simulation platform that demonstrates how modern control theory and lightweight concurrency keep complex supply chains calm under sudden demand spikes, shipping delays, and duplicate events.

---

## Why This Matters: The Bullwhip Effect

Imagine customer demand at a store doubles overnight — from 100 units to 200.

A naive store reorders aggressively. The wholesaler sees a massive spike and panics even harder. By the time the signal reaches the factory, a modest retail surge has turned into a chaotic production spike, followed by costly overstock and empty shelves. This amplification is known as the **Bullwhip Effect**.

**This project solves it.** Instead of reacting blindly to every spike, each node in the supply chain smooths incoming demand and accounts for stock *already on the truck* before placing a new order.

---

## Key Results at a Glance

Verified across automated tests, historical event replay, and a **5,000-agent** concurrency benchmark (1,250 independent 4-stage supply chains running simultaneously):

| Highlight | Result | Why It Matters |
| :--- | :--- | :--- |
| **Factory Order Volatility** | **-99.9%** reduction in historical replay (`588.1` → `0.38` BWR) | Turns violent panic ordering into smooth, predictable production |
| **Customer Fill Rate** | **99.8%** vs. `84.2%` baseline (+15.6%) | Keeps shelves stocked even during shocks and transit delays |
| **Concurrency Throughput** | **423,843 events/sec** (~50× faster than a 64-thread pool) | Proves Java 21 Virtual Threads scale effortlessly under load |
| **Latency (p95 / p99)** | **22.9 ms / 28.2 ms** | Predictable responsiveness across 5,000 concurrent agents |
| **Reliability Under Chaos** | **0 dropped messages**, **0 thread-pinning warnings** | Handles 3× delays, demand spikes, and duplicate shipments cleanly |

> **What is BWR (Bullwhip Ratio)?** It measures how much orders swing compared to actual customer demand.
> - **BWR > 1.0**: Orders are swinging wildly (panic ordering).
> - **BWR ≤ 1.0**: Orders are calmer than demand (healthy, dampened supply chain).

---

## How It Works

```mermaid
flowchart LR
    C["Customer Demand"] --> R["Retailer"]
    R --> W["Wholesaler"]
    W --> D["Distributor"]
    D --> F["Factory"]

    F -. "Events (Avro)" .-> K["Kafka / Redpanda"]
    K -. "Live Metrics" .-> P["Prometheus + Grafana"]
    K -. "History" .-> T["TimescaleDB"]
```

- **Each node is an isolated, lock-free actor** running on its own Java 21 Virtual Thread — no shared-state deadlocks or thread starvation.
- **Fault-tolerant event backbone**: Orders and shipments use strict Avro schemas, composite partitioning (`region:skuId`) to preserve per-product ordering, idempotent publishing, and Dead Letter Queues (DLQs) for malformed events.
- **Built-in chaos testing**: Injects transit delays, sudden demand pulses, and duplicate shipment events to verify real-world resilience (duplicate shipments are automatically filtered out).
- **Live web control room & observability**: Includes a built-in browser dashboard on port `8080`, plus optional Docker-based Prometheus, Grafana, Redpanda Console, and TimescaleDB dashboards.

### Project Structure

| Module | Responsibility |
| :--- | :--- |
| **`controller-core`** | Pure business logic, immutable state, baseline ordering rule, and the dampening controller (zero framework dependencies). |
| **`event-schemas`** | Apache Avro event contracts, serialization helpers, and composite partition-key routing (`region:skuId`). |
| **`orchestrator-service`** | 5,000-agent simulation engine, chaos injector, Kafka publisher/router, historical replay runner, benchmark reporter, and live web demo. |
| **`telemetry-service`** | Real-time Bullwhip Ratio tracking, Prometheus metrics exporter, and non-blocking TimescaleDB batch writer. |

---

## Quick Start

### Prerequisites
- **JDK 21** (e.g., Eclipse Temurin / Adoptium 21) on `PATH` or via `JAVA_HOME`.
- **Docker** *(optional)* — only needed for the full Redpanda, Prometheus, Grafana, and TimescaleDB stack and container integration tests.

### 1. Launch the Live Interactive Demo (Windows One-Click)
Double-click [run-demo.bat](run-demo.bat) or run from PowerShell:
```powershell
.\run-demo.bat
```
*(Or `.\run-demo.ps1`)*

This boots 5,000 virtual-thread agents, starts the live telemetry server (and Docker stack if available), opens **[http://localhost:8080](http://localhost:8080)** in your browser, and cleans up all processes when you press `Ctrl+C`.

From the browser control room you can trigger **demand shocks**, fire **transient spikes**, and **toggle 3× transit delays** live to watch the system stabilize in real time.

### 2. Run Manually (Any OS)
```bash
# Linux / macOS
./gradlew :orchestrator-service:runLiveDemo --no-daemon

# Windows
.\gradlew.bat :orchestrator-service:runLiveDemo --no-daemon
```
- **Web Control Room**: [http://localhost:8080](http://localhost:8080)
- **Prometheus Metrics**: [http://localhost:8080/actuator/prometheus](http://localhost:8080/actuator/prometheus)

### 3. Run Tests & Benchmarks
```bash
# Run multi-module verification suite (with virtual-thread pinning checks)
./gradlew test -Djdk.tracePinnedThreads=short --no-daemon

# Generate a fresh 5,000-agent benchmark report
./gradlew :orchestrator-service:runBenchmark --args="20" --no-daemon
```
*(Report saved to `orchestrator-service/build/reports/portfolio-benchmark.md`.)*

### 4. Start the Full Observability Stack *(Optional, requires Docker)*
```bash
docker compose up -d
```
- **Grafana** *(Supply Chain Telemetry dashboard)*: [http://localhost:3000](http://localhost:3000) (`admin` / `admin`)
- **Prometheus**: [http://localhost:9090](http://localhost:9090)
- **Redpanda Console**: [http://localhost:8082](http://localhost:8082)
- **Redpanda Schema Registry**: [http://localhost:8081](http://localhost:8081)
- **TimescaleDB**: `localhost:5432` (`supplychain` / `orchestrator` / `orchestrator`)

---

<details>
<summary><strong>Engineering Deep Dive: Math, Benchmarks & Architecture Decisions</strong></summary>

### Control Theory Formulation

- **Bullwhip Ratio (BWR)**:
  $$BWR_k = \frac{\text{Var}(O_t^{(k)})}{\text{Var}(D_t)}$$

- **Naive Order-Up-To Policy (Baseline)**:
  $$I_t = \text{onHandInventory} - \text{backorders}, \qquad O_t = \max(0, D_t + (I^* - I_t))$$
  Ignores inventory already in transit ($W_t$), causing double-ordering under lead times $L$.

- **APIOBPCS Dampening Controller** *(Automatic Pipeline, Inventory, and Order-Based Production Control System)*:
  - Demand smoothing (EWMA): $\hat{D}_t = \alpha D_t + (1 - \alpha)\hat{D}_{t-1}, \quad \alpha \in (0, 1]$
  - Target pipeline stock: $W^* = \hat{D}_t \cdot L$
  - Dampened order emission:
    $$O_t = \max\left(0,\; \hat{D}_t + \frac{I^* - I_t}{T_i} + \frac{W^* - W_t}{T_w}\right)$$

### Deterministic 4-Echelon Verification

| Scenario | NaiveOrderUpToPolicy | ApiobpcsController | Result |
| :--- | :--- | :--- | :--- |
| **Step-Demand Shock** ($100 \to 200$) | BWR = `331.5719` | BWR = **`0.6144`** | Dampened ($\le 1.0$) |
| **Sinusoidal Demand** ($150 \pm 50$) | BWR = `574.5178` (Var `724,182.05`) | BWR = **`0.0191`** (Var `24.05`) | **>99.99%** variance reduction |

### Virtual Threads vs. Fixed Platform Thread Pool (5,000 Agents Under Chaos)

| Metric | Platform Threads (Pool-64) | Virtual Threads (1 per agent) |
| :--- | :--- | :--- |
| **Throughput** | `8,594` events/sec | **`423,843` events/sec** (~50×) |
| **p50 / p95 / p99 Latency** | `4.27` / `7.97` / `9.40` ms | `11.34` / `22.89` / `28.24` ms |
| **Peak Heap** | `69.67` MB | `201.54` MB |
| **Factory BWR** | `1.1475` *(starvation lag)* | **`0.8673`** ($\le 1.0$ PASS) |

### Historical Kafka Topic Replay (Same Event Stream, Offset 0)

| Metric | NaiveOrderUpToPolicy | ApiobpcsController | Delta |
| :--- | :--- | :--- | :--- |
| **Retailer BWR** | `19.4737` | `0.5784` | Baseline shock |
| **Wholesaler BWR** | `70.1962` | `0.4591` | Dampened |
| **Distributor BWR** | `200.2737` | `0.4096` | Dampened |
| **Factory BWR** | `588.0984` | **`0.3834`** | **-99.9%** |
| **Factory Order Variance** | `162,159.49` | **`105.72`** | **-99.93%** |
| **Customer Fill Rate** | `100.0%` | **`100.0%`** | Service preserved |

### Portfolio Benchmark (5,000 Agents, 20s Run, 10% Duplicates + Demand Pulses)

| Metric | NaiveOrderUpToPolicy | ApiobpcsController |
| :--- | :--- | :--- |
| **Throughput** | `281,874` events/sec | **`349,660` events/sec** |
| **p99 Latency** | `40.75` ms | `49.66` ms |
| **Peak Heap** | `673.06` MB | `712.72` MB |
| **Factory BWR** | `1,064.9142` | **`2.8039`** (**-99.7%**) |
| **Customer Fill Rate** | `84.2%` | **`99.8%`** (+15.6%) |
| **Carrier Pinning Warnings** | `0` | **`0`** |

### Architectural Decision Records (ADRs)
- [001-composite-kafka-partitioning.md](docs/adr/001-composite-kafka-partitioning.md): Per-SKU causal ordering via `region:skuId` composite keys.
- [002-single-writer-actor-mailboxes-over-locks.md](docs/adr/002-single-writer-actor-mailboxes-over-locks.md): Platform consumer threads + per-agent bounded mailboxes + virtual-thread actors to eliminate locks and carrier pinning.
- [003-apiobpcs-over-naive-replenishment.md](docs/adr/003-apiobpcs-over-naive-replenishment.md): Why EWMA demand smoothing + WIP pipeline feedback outperforms reactive order-up-to rules.

</details>
