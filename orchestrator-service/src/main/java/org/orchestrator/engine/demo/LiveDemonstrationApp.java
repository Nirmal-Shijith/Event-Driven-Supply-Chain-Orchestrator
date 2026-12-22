package org.orchestrator.engine.demo;

import org.orchestrator.controller.policy.ApiobpcsController;
import org.orchestrator.controller.policy.ReplenishmentPolicy;
import org.orchestrator.engine.SimulationEngine;
import org.orchestrator.engine.chaos.ChaosFaultEngine;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.telemetry.PrometheusMetricsExporter;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Standalone live demonstration application booting 5,000 Java 21 Virtual Thread agents,
 * an interactive browser control room, and live terminal telemetry on port 8080.
 */
public class LiveDemonstrationApp {

    private static final int INDEPENDENT_CHAINS = 1_250;
    private static final double TARGET_INVENTORY = 400.0;
    private static final long LEAD_TIME = 2;
    private static final long TICK_INTERVAL_MS = 350;
    private static final int SERVER_PORT = 8080;

    private static final AtomicLong currentTick = new AtomicLong(0);
    private static final AtomicReference<String> activePolicyName = new AtomicReference<>("APIOBPCS");
    private static final AtomicBoolean chaosEnabled = new AtomicBoolean(false);
    private static final AtomicReference<Double> currentBaseDemand = new AtomicReference<>(100.0);
    private static final AtomicReference<Double> transientPulse = new AtomicReference<>(0.0);

    public static void main(String[] args) throws Exception {
        System.out.println("==================================================================================");
        System.out.println("   JAVA 21 MULTI-AGENT SUPPLY CHAIN ORCHESTRATOR - LIVE DEMONSTRATION");
        System.out.println("==================================================================================");
        System.out.println("[Init] Booting 5,000 autonomous virtual-thread agents (1,250 4-echelon networks)...");

        ChaosFaultEngine initialChaos = ChaosFaultEngine.builder()
            .withLeadTimeMultiplier(3.0)
            .withDuplicateShipments(0.0)
            .build();
        initialChaos.setLeadTimeMultiplierEnabled(false);
        initialChaos.setDuplicateShipmentEnabled(false);

        SimulationEngine engine = new SimulationEngine(TICK_INTERVAL_MS, initialChaos);
        ReplenishmentPolicy apiobpcs = new ApiobpcsController(TARGET_INVENTORY, LEAD_TIME, 0.1, 40.0, 2.0);

        for (int i = 0; i < INDEPENDENT_CHAINS; i++) {
            engine.registerFourEchelonChain("demo-" + i, apiobpcs, TARGET_INVENTORY, 100.0, LEAD_TIME, 2000, initialChaos);
        }

        engine.start();

        PrometheusMetricsExporter exporter = new PrometheusMetricsExporter(engine.getTracker(), "APIOBPCS");
        exporter.recordVirtualThreads(5000);
        exporter.startHttpServer(SERVER_PORT);
        setupWebEndpoints(exporter, engine);

        System.out.println("[Ready] 5,000 Agents active on Java 21 Virtual Threads.");
        System.out.println("[Web UI] Interactive Control Room:     http://localhost:" + SERVER_PORT);
        System.out.println("[Metrics] Prometheus Scrape Endpoint:  http://localhost:" + SERVER_PORT + "/actuator/prometheus");
        System.out.println("[Controls] Press Ctrl+C in terminal to stop.");
        System.out.println("----------------------------------------------------------------------------------");
        System.out.printf("%-8s | %-12s | %-12s | %-12s | %-10s | %-12s%n",
            "Tick", "Demand", "Factory Ord", "Retailer BWR", "Fact BWR", "Virtual Thds");
        System.out.println("----------------------------------------------------------------------------------");

        ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "demo-demand-ticker");
            t.setDaemon(true);
            return t;
        });

        ticker.scheduleAtFixedRate(() -> {
            try {
                long tick = currentTick.incrementAndGet();
                double demand = currentBaseDemand.get() + transientPulse.getAndSet(0.0);
                engine.driveCustomerDemand(demand, tick);

                if (tick % 3 == 0) {
                    double retBwr = engine.getTracker().computeBwr(Echelon.RETAILER);
                    double factBwr = engine.getTracker().computeBwr(Echelon.FACTORY);
                    double factOrdVar = engine.getTracker().computeAggregateOrderVariance(Echelon.FACTORY);

                    System.out.printf("%-8d | %-12.1f | %-12.2f | %-12.4f | %-10.4f | %-12d%n",
                        tick, demand, Math.sqrt(factOrdVar), retBwr, factBwr, 5000);
                }
            } catch (Exception ignored) {}
        }, 500, TICK_INTERVAL_MS, TimeUnit.MILLISECONDS);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\n[Shutdown] Stopping simulation engine and HTTP servers...");
            ticker.shutdownNow();
            engine.stop();
            exporter.close();
            System.out.println("[Shutdown] Clean exit complete.");
        }));

        Thread.currentThread().join();
    }

    private static void setupWebEndpoints(PrometheusMetricsExporter exporter, SimulationEngine engine) {
        exporter.registerContext("/", exchange -> {
            if (!exchange.getRequestMethod().equalsIgnoreCase("GET")) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            sendResponse(exchange, "text/html; charset=utf-8", getDashboardHtml());
        });

        exporter.registerContext("/api/status", exchange -> {
            double retBwr = engine.getTracker().computeBwr(Echelon.RETAILER);
            double whsBwr = engine.getTracker().computeBwr(Echelon.WHOLESALER);
            double dstBwr = engine.getTracker().computeBwr(Echelon.DISTRIBUTOR);
            double factBwr = engine.getTracker().computeBwr(Echelon.FACTORY);

            double retVar = engine.getTracker().computeAggregateOrderVariance(Echelon.RETAILER);
            double factVar = engine.getTracker().computeAggregateOrderVariance(Echelon.FACTORY);

            long heapUsed = (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024 * 1024);

            String json = String.format(
                "{\"tick\":%d,\"demand\":%.1f,\"policy\":\"%s\",\"chaos\":%b," +
                "\"bwr\":{\"retailer\":%.4f,\"wholesaler\":%.4f,\"distributor\":%.4f,\"factory\":%.4f}," +
                "\"variance\":{\"retailer\":%.2f,\"factory\":%.2f}," +
                "\"virtualThreads\":5000,\"heapMb\":%d}",
                currentTick.get(), currentBaseDemand.get(), activePolicyName.get(), chaosEnabled.get(),
                retBwr, whsBwr, dstBwr, factBwr, retVar, factVar, heapUsed
            );

            sendResponse(exchange, "application/json", json);
        });

        exporter.registerContext("/api/command", exchange -> {
            String query = exchange.getRequestURI().getQuery();
            if (query != null) {
                if (query.contains("cmd=shock")) {
                    currentBaseDemand.set(currentBaseDemand.get() == 100.0 ? 200.0 : 100.0);
                } else if (query.contains("cmd=pulse")) {
                    transientPulse.set(100.0);
                } else if (query.contains("cmd=chaos")) {
                    boolean enabled = !chaosEnabled.get();
                    chaosEnabled.set(enabled);
                    engine.getChaosEngine().setLeadTimeMultiplierEnabled(enabled);
                }
            }
            sendResponse(exchange, "application/json", "{\"status\":\"ok\"}");
        });
    }

    private static void sendResponse(com.sun.net.httpserver.HttpExchange exchange, String contentType, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String getDashboardHtml() {
        return """
        <!DOCTYPE html>
        <html lang="en">
        <head>
            <meta charset="UTF-8">
            <meta name="viewport" content="width=device-width, initial-scale=1.0">
            <title>Supply Chain Orchestrator - Real-Time Control Room</title>
            <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
            <style>
                body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0f172a; color: #f8fafc; margin: 0; padding: 24px; }
                .header { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid #334155; padding-bottom: 16px; margin-bottom: 24px; }
                .grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 16px; margin-bottom: 24px; }
                .card { background: #1e293b; border-radius: 8px; padding: 18px; border: 1px solid #334155; }
                .stat-val { font-size: 32px; font-weight: bold; margin-top: 8px; }
                .green { color: #22c55e; }
                .yellow { color: #eab308; }
                .red { color: #ef4444; }
                .btn-group { display: flex; gap: 12px; margin-bottom: 24px; }
                button { background: #2563eb; color: white; border: none; padding: 12px 20px; border-radius: 6px; cursor: pointer; font-weight: 600; font-size: 14px; transition: background 0.15s; }
                button:hover { background: #1d4ed8; }
                .chart-container { background: #1e293b; border-radius: 8px; padding: 20px; border: 1px solid #334155; height: 420px; }
            </style>
        </head>
        <body>
            <div class="header">
                <div>
                    <h1 style="margin: 0; font-size: 26px;">Autonomous Supply Chain Orchestrator</h1>
                    <div style="color: #94a3b8; font-size: 14px; margin-top: 6px;">5,000 Agents on Java 21 Virtual Threads &bull; Real-Time APIOBPCS Control</div>
                </div>
                <div style="text-align: right;">
                    <div style="font-size: 14px; color: #94a3b8;">Active Policy: <span id="policy" style="color: #38bdf8; font-weight: bold;">APIOBPCS</span></div>
                    <div style="font-size: 14px; color: #94a3b8; margin-top: 4px;">Fleet Virtual Threads: <span style="color: #4ade80; font-weight: bold;">5,000</span></div>
                </div>
            </div>

            <div class="btn-group">
                <button onclick="sendCmd('shock')">&#9889; Step-Demand Shock (100 &harr; 200)</button>
                <button onclick="sendCmd('pulse')">&#128293; Transient Demand Pulse (+100)</button>
                <button onclick="sendCmd('chaos')">&#127922; Toggle Chaos Faults (3x Transit Delay)</button>
            </div>

            <div class="grid">
                <div class="card">
                    <div style="color: #94a3b8; font-size: 13px;">Retailer BWR (Customer Echelon)</div>
                    <div id="ret-bwr" class="stat-val green">1.0000</div>
                </div>
                <div class="card">
                    <div style="color: #94a3b8; font-size: 13px;">Wholesaler BWR</div>
                    <div id="whs-bwr" class="stat-val green">0.9500</div>
                </div>
                <div class="card">
                    <div style="color: #94a3b8; font-size: 13px;">Distributor BWR</div>
                    <div id="dst-bwr" class="stat-val green">0.8900</div>
                </div>
                <div class="card">
                    <div style="color: #94a3b8; font-size: 13px;">Factory BWR (Target &le; 1.0)</div>
                    <div id="fact-bwr" class="stat-val green">0.8673</div>
                </div>
            </div>

            <div class="chart-container">
                <canvas id="waveformChart"></canvas>
            </div>

            <script>
                const ctx = document.getElementById('waveformChart').getContext('2d');
                const chart = new Chart(ctx, {
                    type: 'line',
                    data: {
                        labels: [],
                        datasets: [
                            { label: 'Customer Demand (Shock Wave)', borderColor: '#f97316', backgroundColor: 'transparent', data: [], tension: 0.1 },
                            { label: 'Retailer Order Variance', borderColor: '#38bdf8', backgroundColor: 'transparent', data: [], tension: 0.2 },
                            { label: 'Factory Order Variance (APIOBPCS Dampened)', borderColor: '#22c55e', backgroundColor: 'transparent', data: [], tension: 0.2 }
                        ]
                    },
                    options: {
                        responsive: true,
                        maintainAspectRatio: false,
                        animation: false,
                        scales: {
                            x: { grid: { color: '#334155' }, ticks: { color: '#94a3b8' } },
                            y: { grid: { color: '#334155' }, ticks: { color: '#94a3b8' } }
                        },
                        plugins: { legend: { labels: { color: '#f8fafc' } } }
                    }
                });

                function sendCmd(cmd) {
                    fetch('/api/command?cmd=' + cmd);
                }

                async function updateStatus() {
                    try {
                        const res = await fetch('/api/status');
                        const data = await res.json();
                        
                        document.getElementById('policy').innerText = data.policy;
                        document.getElementById('ret-bwr').innerText = data.bwr.retailer.toFixed(4);
                        document.getElementById('whs-bwr').innerText = data.bwr.wholesaler.toFixed(4);
                        document.getElementById('dst-bwr').innerText = data.bwr.distributor.toFixed(4);
                        
                        const factEl = document.getElementById('fact-bwr');
                        factEl.innerText = data.bwr.factory.toFixed(4);
                        factEl.className = 'stat-val ' + (data.bwr.factory <= 1.0 ? 'green' : (data.bwr.factory <= 2.0 ? 'yellow' : 'red'));

                        if (chart.data.labels.length > 35) {
                            chart.data.labels.shift();
                            chart.data.datasets.forEach(ds => ds.data.shift());
                        }
                        chart.data.labels.push('T' + data.tick);
                        chart.data.datasets[0].data.push(data.demand);
                        chart.data.datasets[1].data.push(Math.sqrt(data.variance.retailer));
                        chart.data.datasets[2].data.push(Math.sqrt(data.variance.factory));
                        chart.update();
                    } catch (e) {}
                }
                setInterval(updateStatus, 500);
            </script>
        </body>
        </html>
        """;
    }
}
