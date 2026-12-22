package org.orchestrator.telemetry;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.engine.telemetry.SlidingWindowBwrTracker;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Micrometer Prometheus metrics exporter exposing real-time supply chain BWR,
 * order variance, and virtual thread telemetry.
 */
public class PrometheusMetricsExporter implements AutoCloseable {

    private final PrometheusMeterRegistry registry;
    private final SlidingWindowBwrTracker tracker;
    private final String activePolicy;
    private final ScheduledExecutorService exportScheduler;
    private final AtomicInteger virtualThreadCount = new AtomicInteger(0);
    private HttpServer httpServer;

    private final Map<Echelon, Double> cachedBwr = new ConcurrentHashMap<>();
    private final Map<Echelon, Double> cachedOrderVariance = new ConcurrentHashMap<>();

    public PrometheusMetricsExporter(SlidingWindowBwrTracker tracker, String activePolicy) {
        this.registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        this.tracker = tracker;
        this.activePolicy = activePolicy;
        this.exportScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "telemetry-metrics-exporter");
            t.setDaemon(true);
            return t;
        });

        initStandardBinders();
        initSupplyChainMeters();
        startPeriodicExport();
    }

    private void initStandardBinders() {
        new JvmMemoryMetrics().bindTo(registry);
        new JvmGcMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);

        Gauge.builder("jvm.threads.virtual.count", this, PrometheusMetricsExporter::estimateVirtualThreadCount)
            .description("Active Java 21 Virtual Threads executing agent actor loops")
            .register(registry);
    }

    private void initSupplyChainMeters() {
        for (Echelon echelon : Echelon.values()) {
            cachedBwr.put(echelon, 0.0);
            cachedOrderVariance.put(echelon, 0.0);

            Gauge.builder("supplychain.bwr.ratio", this, exp -> exp.cachedBwr.getOrDefault(echelon, 0.0))
                .tag("echelon", echelon.name())
                .tag("policy", activePolicy)
                .description("Bullwhip Ratio: Var(O_t^(k)) / Var(D_t)")
                .register(registry);

            Gauge.builder("supplychain.order.variance", this, exp -> exp.cachedOrderVariance.getOrDefault(echelon, 0.0))
                .tag("echelon", echelon.name())
                .description("Order emission variance at echelon k")
                .register(registry);
        }
    }

    private void startPeriodicExport() {
        exportScheduler.scheduleAtFixedRate(this::refreshMetricsSnapshot, 500, 500, TimeUnit.MILLISECONDS);
    }

    public void refreshMetricsSnapshot() {
        for (Echelon echelon : Echelon.values()) {
            cachedBwr.put(echelon, tracker.computeBwr(echelon));
            cachedOrderVariance.put(echelon, tracker.computeAggregateOrderVariance(echelon));
        }
    }

    public void recordVirtualThreads(int count) {
        this.virtualThreadCount.set(count);
    }

    private double estimateVirtualThreadCount() {
        int customCount = virtualThreadCount.get();
        if (customCount > 0) return customCount;
        ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        return bean.getThreadCount();
    }

    public synchronized void startHttpServer(int port) throws IOException {
        if (httpServer != null) return;
        httpServer = HttpServer.create(new InetSocketAddress(port), 0);
        httpServer.createContext("/actuator/prometheus", this::handleScrape);
        httpServer.createContext("/metrics", this::handleScrape);
        httpServer.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        httpServer.start();
    }

    public synchronized void registerContext(String path, com.sun.net.httpserver.HttpHandler handler) {
        if (httpServer != null) {
            httpServer.createContext(path, handler);
        }
    }

    public HttpServer getHttpServer() {
        return httpServer;
    }

    public synchronized void stopHttpServer() {
        if (httpServer != null) {
            httpServer.stop(0);
            httpServer = null;
        }
    }

    private void handleScrape(HttpExchange exchange) throws IOException {
        refreshMetricsSnapshot();
        byte[] response = registry.scrape().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
        exchange.sendResponseHeaders(200, response.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(response);
        }
    }

    public String scrape() {
        refreshMetricsSnapshot();
        return registry.scrape();
    }

    public PrometheusMeterRegistry getRegistry() {
        return registry;
    }

    public int getHttpPort() {
        return httpServer != null ? httpServer.getAddress().getPort() : -1;
    }

    @Override
    public void close() {
        stopHttpServer();
        exportScheduler.shutdownNow();
    }
}
