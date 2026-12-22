package org.orchestrator.telemetry.timescale;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

public class TimescaleBatchExporterTest {

    @Test
    @DisplayName("TimescaleBatchExporter enqueues non-blocking records and executes batch inserts")
    void testBatchEnqueueAndInsert() throws Exception {
        AtomicInteger batchExecutions = new AtomicInteger(0);
        AtomicInteger addedRecords = new AtomicInteger(0);

        PreparedStatement mockPs = (PreparedStatement) java.lang.reflect.Proxy.newProxyInstance(
            PreparedStatement.class.getClassLoader(),
            new Class<?>[]{PreparedStatement.class},
            (proxy, method, args) -> {
                if (method.getName().equals("addBatch")) {
                    addedRecords.incrementAndGet();
                    return null;
                }
                if (method.getName().equals("executeBatch")) {
                    batchExecutions.incrementAndGet();
                    return new int[]{1};
                }
                return null;
            }
        );

        Connection mockConn = (Connection) java.lang.reflect.Proxy.newProxyInstance(
            Connection.class.getClassLoader(),
            new Class<?>[]{Connection.class},
            (proxy, method, args) -> {
                if (method.getName().equals("prepareStatement")) {
                    return mockPs;
                }
                return null;
            }
        );

        DataSource mockDs = (DataSource) java.lang.reflect.Proxy.newProxyInstance(
            DataSource.class.getClassLoader(),
            new Class<?>[]{DataSource.class},
            (proxy, method, args) -> {
                if (method.getName().equals("getConnection")) {
                    return mockConn;
                }
                return null;
            }
        );

        try (TimescaleBatchExporter exporter = new TimescaleBatchExporter(mockDs, 1000, 50)) {
            MetricSnapshotRecord record = new MetricSnapshotRecord(
                Instant.now(), 1L, "US-EAST", "SKU-1", "FACTORY", "APIOBPCS",
                100.0, 100.0, 400.0, 200.0, 0.0, 0.65, 12.5
            );

            exporter.enqueue(record);
            assertEquals(1, exporter.getTotalEnqueued());
            assertEquals(1, exporter.getQueueSize());

            int inserted = exporter.drainAndInsertBatch();
            assertEquals(1, inserted);
            assertEquals(1, exporter.getTotalInserted());
            assertEquals(0, exporter.getQueueSize());
            assertEquals(1, addedRecords.get());
            assertEquals(1, batchExecutions.get());
        }
    }
}
