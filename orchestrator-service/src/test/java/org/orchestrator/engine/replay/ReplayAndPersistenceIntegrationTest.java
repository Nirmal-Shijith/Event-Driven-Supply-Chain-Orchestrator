package org.orchestrator.engine.replay;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.orchestrator.controller.model.DomainEvent;
import org.orchestrator.engine.kafka.KafkaEventPublisher;
import org.orchestrator.engine.model.Echelon;
import org.orchestrator.telemetry.timescale.MetricSnapshotRecord;
import org.orchestrator.telemetry.timescale.TimescaleBatchExporter;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.redpanda.RedpandaContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class ReplayAndPersistenceIntegrationTest {

    private static boolean isDockerAvailable() {
        try {
            return DockerClientFactory.instance().isDockerAvailable();
        } catch (Throwable t) {
            return false;
        }
    }

    @Test
    @DisplayName("Deterministic Verification Gate: Topic Replay & Non-blocking Batch Persistence (In-Memory)")
    void testDeterministicReplayAndBatchPersistenceGate() throws Exception {
        int ticks = 60;
        List<DomainEvent.DemandObserved> demandEvents = new ArrayList<>();
        Instant now = Instant.now();

        for (int t = 0; t < ticks; t++) {
            double qty = (t >= 15 && t < 25) ? 150.0 : 100.0;
            demandEvents.add(new DomainEvent.DemandObserved(
                UUID.randomUUID().toString(),
                "retailer-gate",
                "SKU-4029",
                "US-EAST",
                qty,
                t,
                now.plusSeconds(t)
            ));
        }

        ReplayComparisonReport report = TopicReplayRunner.replay(demandEvents, 400.0, 2);

        assertNotNull(report);
        System.out.println(report.toMarkdownTable());

        // Invariant 1: APIOBPCS dampens demand variance below unity
        assertTrue(report.apiobpcsMetrics().factoryBwr() <= 1.0,
            "APIOBPCS Factory BWR must be <= 1.0, got: " + report.apiobpcsMetrics().factoryBwr());
        assertTrue(report.naiveMetrics().factoryBwr() > 2.0,
            "Naive Factory BWR must amplify variance > 2.0, got: " + report.naiveMetrics().factoryBwr());

        // Invariant 2: Higher or equal customer fill rate
        assertTrue(report.apiobpcsMetrics().customerFillRatePercent() >= report.naiveMetrics().customerFillRatePercent(),
            "APIOBPCS fill rate must be >= Naive fill rate");

        // Invariant 3: TimescaleDB batch exporter drains non-blocking without throwing
        AtomicInteger batchCount = new AtomicInteger(0);
        PreparedStatement mockPs = (PreparedStatement) java.lang.reflect.Proxy.newProxyInstance(
            PreparedStatement.class.getClassLoader(),
            new Class<?>[]{PreparedStatement.class},
            (proxy, method, args) -> {
                if (method.getName().equals("executeBatch")) {
                    batchCount.incrementAndGet();
                    return new int[]{1};
                }
                return null;
            }
        );
        Connection mockConn = (Connection) java.lang.reflect.Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (proxy, method, args) -> "prepareStatement".equals(method.getName()) ? mockPs : null
        );
        DataSource mockDs = (DataSource) java.lang.reflect.Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[]{DataSource.class},
            (proxy, method, args) -> "getConnection".equals(method.getName()) ? mockConn : null
        );

        try (TimescaleBatchExporter exporter = new TimescaleBatchExporter(mockDs, 100, 100)) {
            for (int t = 0; t < ticks; t++) {
                exporter.enqueue(new MetricSnapshotRecord(
                    now.plusSeconds(t), t, "US-EAST", "SKU-4029", "FACTORY", "APIOBPCS",
                    200.0, 195.0, 390.0, 395.0, 0.0, report.apiobpcsMetrics().factoryBwr(), 24.5
                ));
            }
            exporter.flush();
            assertEquals(ticks, exporter.getTotalEnqueued());
            assertEquals(ticks, exporter.getTotalInserted());
            assertEquals(0, exporter.getQueueSize());
            assertTrue(batchCount.get() > 0);
        }
    }

    @Test
    @Timeout(value = 180, unit = TimeUnit.SECONDS)
    @DisplayName("Phase 5 Verification Gate: Ephemeral Redpanda & TimescaleDB Container Integration")
    void testTestcontainersRedpandaAndTimescaleGate() throws Exception {
        Assumptions.assumeTrue(isDockerAvailable(), "Docker is required for Phase 5 Testcontainers integration test");

        try (
            RedpandaContainer redpanda = new RedpandaContainer("docker.redpanda.com/redpandadata/redpanda:v24.1.8");
            PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>(DockerImageName.parse("timescale/timescaledb-ha:pg16")
                .asCompatibleSubstituteFor("postgres"))
                .withDatabaseName("supplychain")
                .withUsername("orchestrator")
                .withPassword("orchestrator")
        ) {
            redpanda.start();
            postgres.start();

            String bootstrapServers = redpanda.getBootstrapServers();
            String jdbcUrl = postgres.getJdbcUrl();

            // 1. Initialize TimescaleDB table
            try (Connection conn = postgres.createConnection("")) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("""
                        CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;
                        CREATE TABLE IF NOT EXISTS supply_chain_metrics (
                            time TIMESTAMPTZ NOT NULL,
                            tick BIGINT NOT NULL,
                            region VARCHAR(50) NOT NULL,
                            sku_id VARCHAR(50) NOT NULL,
                            echelon VARCHAR(20) NOT NULL,
                            policy VARCHAR(50) NOT NULL,
                            demand_quantity DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                            order_quantity DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                            on_hand_inventory DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                            pipeline_inventory DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                            backorders DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                            bwr_ratio DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                            order_variance DOUBLE PRECISION NOT NULL DEFAULT 0.0
                        );
                        SELECT create_hypertable('supply_chain_metrics', 'time', if_not_exists => TRUE);
                        """);
                }
            }

            // 2. Create partitioned Kafka topic
            try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", bootstrapServers))) {
                admin.createTopics(List.of(new NewTopic(KafkaEventPublisher.TOPIC_DEMAND, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
            }

            // 3. Publish recorded demand shock events
            int ticks = 40;
            try (KafkaEventPublisher publisher = new KafkaEventPublisher(bootstrapServers)) {
                Instant now = Instant.now();
                for (int t = 0; t < ticks; t++) {
                    double qty = (t >= 10 && t < 18) ? 150.0 : 100.0;
                    publisher.publish(new DomainEvent.DemandObserved(
                        UUID.randomUUID().toString(),
                        "retailer-container",
                        "SKU-4029",
                        "US-EAST",
                        qty,
                        t,
                        now.plusSeconds(t)
                    )).get(5, TimeUnit.SECONDS);
                }
                publisher.flush();
            }

            // 4. Replay from Kafka partition 0 offset 0
            Properties consumerProps = new Properties();
            consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "replay-gate-group");
            consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

            ReplayComparisonReport report;
            try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(consumerProps)) {
                report = TopicReplayRunner.replayFromKafka(
                    consumer,
                    KafkaEventPublisher.TOPIC_DEMAND,
                    0,
                    400.0,
                    2,
                    Duration.ofSeconds(2)
                );
            }

            assertNotNull(report);
            assertTrue(report.apiobpcsMetrics().factoryBwr() <= 1.0);
            assertTrue(report.apiobpcsMetrics().customerFillRatePercent() >= report.naiveMetrics().customerFillRatePercent());

            // 5. Batch export metrics to TimescaleDB
            try (TimescaleBatchExporter exporter = new TimescaleBatchExporter(jdbcUrl, "orchestrator", "orchestrator", 100, 100)) {
                for (int t = 0; t < ticks; t++) {
                    exporter.enqueue(new MetricSnapshotRecord(
                        Instant.now().plusSeconds(t), t, "US-EAST", "SKU-4029", "FACTORY", "APIOBPCS",
                        200.0, 195.0, 390.0, 395.0, 0.0, report.apiobpcsMetrics().factoryBwr(), 24.5
                    ));
                }
                exporter.flush();
                assertEquals(ticks, exporter.getTotalInserted());
            }

            // 6. Query TimescaleDB hypertable row count
            try (Connection conn = postgres.createConnection("")) {
                try (Statement stmt = conn.createStatement()) {
                    ResultSet rs = stmt.executeQuery("SELECT count(*) FROM supply_chain_metrics WHERE policy = 'APIOBPCS'");
                    assertTrue(rs.next());
                    assertEquals(ticks, rs.getLong(1));
                }
            }
        }
    }
}
