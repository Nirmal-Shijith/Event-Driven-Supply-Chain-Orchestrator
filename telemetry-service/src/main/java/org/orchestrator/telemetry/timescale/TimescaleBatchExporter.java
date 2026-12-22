package org.orchestrator.telemetry.timescale;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Non-blocking, periodic batch exporter persisting supply chain telemetry snapshots
 * to TimescaleDB via JDBC executeBatch(), ensuring zero I/O blocking inside virtual-thread actors.
 */
public class TimescaleBatchExporter implements AutoCloseable {

    private static final String INSERT_SQL = """
        INSERT INTO supply_chain_metrics (
            time, tick, region, sku_id, echelon, policy,
            demand_quantity, order_quantity, on_hand_inventory,
            pipeline_inventory, backorders, bwr_ratio, order_variance
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

    private final DataSource dataSource;
    private final boolean ownsDataSource;
    private final ConcurrentLinkedQueue<MetricSnapshotRecord> buffer = new ConcurrentLinkedQueue<>();
    private final ScheduledExecutorService scheduler;
    private final int maxBatchSize;
    private final AtomicBoolean running = new AtomicBoolean(true);

    private final AtomicLong totalEnqueued = new AtomicLong(0);
    private final AtomicLong totalInserted = new AtomicLong(0);
    private final AtomicLong totalFailedBatches = new AtomicLong(0);

    public TimescaleBatchExporter(DataSource dataSource, long intervalMs, int maxBatchSize) {
        this(dataSource, false, intervalMs, maxBatchSize);
    }

    public TimescaleBatchExporter(String jdbcUrl, String username, String password, long intervalMs, int maxBatchSize) {
        this(createHikariDataSource(jdbcUrl, username, password), true, intervalMs, maxBatchSize);
    }

    private TimescaleBatchExporter(DataSource dataSource, boolean ownsDataSource, long intervalMs, int maxBatchSize) {
        this.dataSource = dataSource;
        this.ownsDataSource = ownsDataSource;
        this.maxBatchSize = maxBatchSize;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "timescaledb-batch-exporter");
            t.setDaemon(true);
            return t;
        });

        this.scheduler.scheduleAtFixedRate(this::drainAndInsertBatch, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private static HikariDataSource createHikariDataSource(String jdbcUrl, String username, String password) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(4);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(3000);
        config.setIdleTimeout(30000);
        return new HikariDataSource(config);
    }

    /**
     * Non-blocking snapshot ingestion: takes sub-microsecond time to push to queue,
     * ensuring zero lock contention or storage I/O on calling virtual thread agents.
     */
    public void enqueue(MetricSnapshotRecord record) {
        if (running.get() && record != null) {
            buffer.offer(record);
            totalEnqueued.incrementAndGet();
        }
    }

    /**
     * Drains pending records from the non-blocking buffer and executes batch INSERT into TimescaleDB.
     */
    public synchronized int drainAndInsertBatch() {
        if (buffer.isEmpty()) {
            return 0;
        }

        List<MetricSnapshotRecord> batch = new ArrayList<>(Math.min(maxBatchSize, buffer.size()));
        MetricSnapshotRecord item;
        while (batch.size() < maxBatchSize && (item = buffer.poll()) != null) {
            batch.add(item);
        }

        if (batch.isEmpty()) {
            return 0;
        }

        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try (PreparedStatement ps = conn.prepareStatement(INSERT_SQL)) {
                for (MetricSnapshotRecord r : batch) {
                    ps.setTimestamp(1, Timestamp.from(r.time()));
                    ps.setLong(2, r.tick());
                    ps.setString(3, r.region());
                    ps.setString(4, r.skuId());
                    ps.setString(5, r.echelon());
                    ps.setString(6, r.policy());
                    ps.setDouble(7, r.demandQuantity());
                    ps.setDouble(8, r.orderQuantity());
                    ps.setDouble(9, r.onHandInventory());
                    ps.setDouble(10, r.pipelineInventory());
                    ps.setDouble(11, r.backorders());
                    ps.setDouble(12, r.bwrRatio());
                    ps.setDouble(13, r.orderVariance());
                    ps.addBatch();
                }
                ps.executeBatch();
                conn.commit();
                totalInserted.addAndGet(batch.size());
                return batch.size();
            } catch (SQLException e) {
                conn.rollback();
                totalFailedBatches.incrementAndGet();
                return 0;
            }
        } catch (SQLException e) {
            totalFailedBatches.incrementAndGet();
            return 0;
        }
    }

    /**
     * Synchronously drains all buffered records to storage, typically during shutdown or test verification.
     */
    public synchronized void flush() {
        while (!buffer.isEmpty()) {
            int inserted = drainAndInsertBatch();
            if (inserted == 0) break;
        }
    }

    public long getTotalEnqueued() { return totalEnqueued.get(); }
    public long getTotalInserted() { return totalInserted.get(); }
    public long getTotalFailedBatches() { return totalFailedBatches.get(); }
    public int getQueueSize() { return buffer.size(); }

    @Override
    public void close() {
        if (running.compareAndSet(true, false)) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(2, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
            flush();
            if (ownsDataSource && dataSource instanceof AutoCloseable closeable) {
                try {
                    closeable.close();
                } catch (Exception ignored) {}
            }
        }
    }
}
