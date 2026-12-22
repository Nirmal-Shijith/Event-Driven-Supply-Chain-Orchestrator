-- TimescaleDB Hypertable initialization for supply chain telemetry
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

-- Convert to hypertable partitioned on time
SELECT create_hypertable('supply_chain_metrics', 'time', if_not_exists => TRUE);

-- Create composite index covering time and dimensions for fast multi-echelon slicing
CREATE INDEX IF NOT EXISTS idx_scm_composite 
ON supply_chain_metrics (time DESC, region, sku_id, echelon, policy);
