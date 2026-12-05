-- ---------------------------------------------------------------------------
-- Real-time Commercial Fleet Fuel Efficiency Monitor
-- PostgreSQL schema
--
-- This script is executed automatically the first time the postgres container
-- starts with an empty data directory. To re-run it:
--   docker compose down -v
--   docker compose up -d
-- ---------------------------------------------------------------------------

-- ---------------------------------------------------------------------------
-- 1. Rolling-window fuel-efficiency metrics
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fleet_metrics (
    id                       BIGSERIAL PRIMARY KEY,
    vehicle_id               VARCHAR(32)      NOT NULL,
    window_start             TIMESTAMPTZ      NOT NULL,
    window_end               TIMESTAMPTZ      NOT NULL,
    distance_miles           DOUBLE PRECISION NOT NULL DEFAULT 0,
    fuel_gallons             DOUBLE PRECISION NOT NULL DEFAULT 0,
    mpg                      DOUBLE PRECISION,
    avg_speed_mph            DOUBLE PRECISION,
    max_speed_mph            DOUBLE PRECISION,
    idle_seconds             DOUBLE PRECISION NOT NULL DEFAULT 0,
    speeding_events          INTEGER          NOT NULL DEFAULT 0,
    harsh_brake_events       INTEGER          NOT NULL DEFAULT 0,
    cumulative_idle_seconds  DOUBLE PRECISION NOT NULL DEFAULT 0,
    created_at               TIMESTAMPTZ      NOT NULL DEFAULT now(),
    CONSTRAINT uq_fleet_metrics_window
        UNIQUE (vehicle_id, window_start, window_end)
);

CREATE INDEX IF NOT EXISTS idx_fleet_metrics_vehicle_window
    ON fleet_metrics (vehicle_id, window_end DESC);

CREATE INDEX IF NOT EXISTS idx_fleet_metrics_window_end
    ON fleet_metrics (window_end DESC);

-- ---------------------------------------------------------------------------
-- 2. Per-vehicle cumulative state
--    Spark recomputes these totals from fleet_metrics after each batch, so
--    the values are idempotent if a micro-batch is retried.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fleet_vehicle_state (
    vehicle_id               VARCHAR(32)      PRIMARY KEY,
    cumulative_idle_seconds  DOUBLE PRECISION NOT NULL DEFAULT 0,
    cumulative_distance_miles DOUBLE PRECISION NOT NULL DEFAULT 0,
    last_window_end          TIMESTAMPTZ,
    updated_at               TIMESTAMPTZ      NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- 3. Speeding / harsh-braking / idling alerts
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fleet_alerts (
    id             BIGSERIAL PRIMARY KEY,
    vehicle_id     VARCHAR(32)      NOT NULL,
    alert_type     VARCHAR(32)      NOT NULL,
    severity       VARCHAR(16)      NOT NULL DEFAULT 'WARNING',
    speed_mph      DOUBLE PRECISION,
    mpg            DOUBLE PRECISION,
    idle_seconds   DOUBLE PRECISION,
    message        TEXT,
    event_time     TIMESTAMPTZ      NOT NULL,
    created_at     TIMESTAMPTZ      NOT NULL DEFAULT now(),
    CONSTRAINT chk_fleet_alerts_type
        CHECK (alert_type IN ('SPEEDING', 'HARSH_BRAKING', 'IDLING')),
    CONSTRAINT uq_fleet_alerts_event
        UNIQUE (vehicle_id, alert_type, event_time)
);

CREATE INDEX IF NOT EXISTS idx_fleet_alerts_vehicle_time
    ON fleet_alerts (vehicle_id, event_time DESC);

CREATE INDEX IF NOT EXISTS idx_fleet_alerts_type_time
    ON fleet_alerts (alert_type, event_time DESC);

-- ---------------------------------------------------------------------------
-- 4. Staging tables used by Spark JDBC foreachBatch writes.
--    Spark truncates and reloads these, then SQL performs an idempotent
--    INSERT ... ON CONFLICT into the durable tables.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fleet_metrics_stage (
    vehicle_id               VARCHAR(32),
    window_start             TIMESTAMPTZ,
    window_end               TIMESTAMPTZ,
    distance_miles           DOUBLE PRECISION,
    fuel_gallons             DOUBLE PRECISION,
    mpg                      DOUBLE PRECISION,
    avg_speed_mph            DOUBLE PRECISION,
    max_speed_mph            DOUBLE PRECISION,
    idle_seconds             DOUBLE PRECISION,
    speeding_events          INTEGER,
    harsh_brake_events       INTEGER,
    cumulative_idle_seconds  DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS fleet_alerts_stage_event (
    vehicle_id     VARCHAR(32),
    alert_type     VARCHAR(32),
    severity       VARCHAR(16),
    speed_mph      DOUBLE PRECISION,
    mpg            DOUBLE PRECISION,
    idle_seconds   DOUBLE PRECISION,
    message        TEXT,
    event_time     TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS fleet_alerts_stage_idle (
    vehicle_id     VARCHAR(32),
    alert_type     VARCHAR(32),
    severity       VARCHAR(16),
    speed_mph      DOUBLE PRECISION,
    mpg            DOUBLE PRECISION,
    idle_seconds   DOUBLE PRECISION,
    message        TEXT,
    event_time     TIMESTAMPTZ
);

-- ---------------------------------------------------------------------------
-- 5. Convenience views for the dashboard / demo queries
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW fleet_latest_metrics AS
SELECT DISTINCT ON (vehicle_id)
       vehicle_id,
       window_start,
       window_end,
       distance_miles,
       fuel_gallons,
       mpg,
       avg_speed_mph,
       max_speed_mph,
       idle_seconds,
       cumulative_idle_seconds,
       speeding_events,
       harsh_brake_events
FROM fleet_metrics
ORDER BY vehicle_id, window_end DESC;

CREATE OR REPLACE VIEW fleet_cumulative_idle AS
SELECT vehicle_id,
       cumulative_idle_seconds,
       ROUND((cumulative_idle_seconds / 60.0)::numeric, 2) AS cumulative_idle_minutes,
       cumulative_distance_miles,
       last_window_end,
       updated_at
FROM fleet_vehicle_state
ORDER BY cumulative_idle_seconds DESC;

COMMENT ON TABLE fleet_metrics IS
    'One row per vehicle per tumbling window: distance, fuel, MPG, idle time and event counts.';
COMMENT ON TABLE fleet_vehicle_state IS
    'Running totals per vehicle, recomputed from fleet_metrics after each Spark micro-batch.';
COMMENT ON TABLE fleet_alerts IS
    'Speeding, harsh-braking and idling alerts emitted by the Spark streaming job.';
