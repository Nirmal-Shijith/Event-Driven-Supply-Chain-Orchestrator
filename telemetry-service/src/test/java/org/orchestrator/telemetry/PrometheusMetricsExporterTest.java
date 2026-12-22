package org.orchestrator.telemetry;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.engine.telemetry.SlidingWindowBwrTracker;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.junit.jupiter.api.Assertions.*;

public class PrometheusMetricsExporterTest {

    @Test
    @DisplayName("PrometheusMetricsExporter exposes supplychain.bwr.ratio, order variance, and virtual thread count")
    void testMetricsRegistrationAndScrape() throws IOException, InterruptedException {
        SlidingWindowBwrTracker tracker = new SlidingWindowBwrTracker();

        // Feed some test data
        tracker.recordDemand("r-1", 0, 100.0);
        tracker.recordDemand("r-1", 1, 200.0);
        tracker.recordOrder(Echelon.FACTORY, "f-1", 0, 100.0);
        tracker.recordOrder(Echelon.FACTORY, "f-1", 1, 150.0);

        try (PrometheusMetricsExporter exporter = new PrometheusMetricsExporter(tracker, "APIOBPCS")) {
            exporter.recordVirtualThreads(5000);
            exporter.startHttpServer(0); // dynamic port
            int port = exporter.getHttpPort();
            assertTrue(port > 0, "HTTP server must bind to a valid dynamic port");

            // Scrape via HTTP
            HttpClient client = HttpClient.newHttpClient();
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/actuator/prometheus"))
                .GET()
                .build();

            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());

            String body = response.body();
            assertTrue(body.contains("supplychain_bwr_ratio"), "Scrape output must contain supplychain_bwr_ratio");
            assertTrue(body.contains("supplychain_order_variance"), "Scrape output must contain supplychain_order_variance");
            assertTrue(body.contains("jvm_threads_virtual_count"), "Scrape output must contain jvm_threads_virtual_count");
            assertTrue(body.contains("policy=\"APIOBPCS\""), "Metric must be tagged with active policy");
        }
    }
}
