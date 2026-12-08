#!/usr/bin/env python3
"""Role 6: idle, speeding and harsh-braking alerts.

This job is intentionally separate from the teammate's ``streaming_job.py`` so
their MPG code is not modified. It reads the same clean Kafka topic and writes
only the alert-related columns/rows in PostgreSQL:

  * fleet_metrics.idle_seconds / speeding_events / harsh_brake_events
  * fleet_metrics.cumulative_idle_seconds
  * fleet_vehicle_state (running idle/distance totals)
  * fleet_alerts (SPEEDING, HARSH_BRAKING, IDLING)

The parser accepts both clean-topic contracts used in the project:

  * NiFi role-4 branch: speed_mph / fuel_flow_gph
  * completed flow:     `speed_kmh` / `fuel_flow_lph`

so it can read either producer without changing their code.
"""
import os
import sys
import traceback

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_CLEAN_TOPIC", "clean-fleet-telematics")
# Alerts are for live driving, so the add-on starts at the end of the topic by
# default. Set this to "earliest" when testing with a pre-filled test topic.
KAFKA_STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "latest")

PG_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://postgres:5432/fleet")
PG_USER = os.getenv("POSTGRES_USER", "fleet")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "fleetpass")

WINDOW_DURATION = os.getenv("WINDOW_DURATION", "1 minute")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "30 seconds")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")
PING_INTERVAL = float(os.getenv("PING_INTERVAL_SECONDS", "1.0"))
SPEED_LIMIT_MPH = float(os.getenv("SPEED_LIMIT_MPH", "70"))
IDLE_ALERT_SECONDS = float(os.getenv("IDLE_ALERT_SECONDS", "60"))
HARSH_BRAKE_DROP_MPH = float(os.getenv("HARSH_BRAKE_DROP_MPH", "10"))
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark-checkpoints")

KMH_TO_MPH = 0.621371
LPH_TO_GPH = 0.264172

TELEMETRY_SCHEMA = T.StructType(
    [
        T.StructField("vehicle_id", T.StringType(), True),
        T.StructField("ts", T.StringType(), True),
        T.StructField("lat", T.DoubleType(), True),
        T.StructField("lon", T.DoubleType(), True),
        # Merged NiFi flow (role 4) publishes these names.
        T.StructField("speed_mph", T.DoubleType(), True),
        T.StructField("fuel_flow_gph", T.DoubleType(), True),
        # The completed flow publishes these names. Both are accepted.
        T.StructField("speed_kmh", T.DoubleType(), True),
        T.StructField("fuel_flow_lph", T.DoubleType(), True),
        T.StructField("rpm", T.IntegerType(), True),
        T.StructField("ignition", T.StringType(), True),
    ]
)

CREATE_STAGE_SQL = [
    """
    CREATE TABLE IF NOT EXISTS fleet_metrics_stage_alerts (
        vehicle_id          VARCHAR(32),
        window_start        TIMESTAMPTZ,
        window_end          TIMESTAMPTZ,
        avg_speed_mph       DOUBLE PRECISION,
        max_speed_mph       DOUBLE PRECISION,
        idle_seconds        DOUBLE PRECISION,
        speeding_events     INTEGER,
        harsh_brake_events  INTEGER,
        distance_miles      DOUBLE PRECISION,
        fuel_gallons        DOUBLE PRECISION,
        mpg                 DOUBLE PRECISION,
        event_count         INTEGER
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS fleet_alerts_stage_alerts (
        vehicle_id     VARCHAR(32),
        alert_type     VARCHAR(32),
        severity       VARCHAR(16),
        speed_mph      DOUBLE PRECISION,
        mpg            DOUBLE PRECISION,
        idle_seconds   DOUBLE PRECISION,
        message        TEXT,
        event_time     TIMESTAMPTZ
    )
    """,
]

METRICS_UPSERT = """
INSERT INTO fleet_metrics (
    vehicle_id, window_start, window_end,
    idle_seconds, speeding_events, harsh_brake_events
)
SELECT vehicle_id, window_start, window_end,
       idle_seconds, speeding_events, harsh_brake_events
FROM fleet_metrics_stage_alerts
ON CONFLICT (vehicle_id, window_start, window_end) DO UPDATE SET
    idle_seconds       = EXCLUDED.idle_seconds,
    speeding_events    = EXCLUDED.speeding_events,
    harsh_brake_events = EXCLUDED.harsh_brake_events
"""

ALERTS_UPSERT = """
INSERT INTO fleet_alerts (
    vehicle_id, alert_type, severity,
    speed_mph, mpg, idle_seconds, message, event_time
)
SELECT vehicle_id, alert_type, severity,
       speed_mph, mpg, idle_seconds, message, event_time
FROM fleet_alerts_stage_alerts
ON CONFLICT (vehicle_id, alert_type, event_time) DO UPDATE SET
    severity     = EXCLUDED.severity,
    speed_mph    = EXCLUDED.speed_mph,
    mpg          = EXCLUDED.mpg,
    idle_seconds = EXCLUDED.idle_seconds,
    message      = EXCLUDED.message
"""

# Recompute the running idle total for the vehicles touched by this batch.
CUMULATIVE_REFRESH = """
WITH affected AS (
    SELECT DISTINCT vehicle_id FROM fleet_metrics_stage_alerts
),
ranked AS (
    SELECT m.id,
           SUM(m.idle_seconds) OVER (
               PARTITION BY m.vehicle_id
               ORDER BY m.window_start, m.window_end
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS cumulative
    FROM fleet_metrics m
    JOIN affected a ON a.vehicle_id = m.vehicle_id
)
UPDATE fleet_metrics m
SET cumulative_idle_seconds = r.cumulative
FROM ranked r
WHERE m.id = r.id
  AND m.cumulative_idle_seconds IS DISTINCT FROM r.cumulative
"""

STATE_REFRESH = """
INSERT INTO fleet_vehicle_state (
    vehicle_id, cumulative_idle_seconds, cumulative_distance_miles,
    last_window_end, updated_at
)
SELECT vehicle_id,
       COALESCE(SUM(idle_seconds), 0),
       COALESCE(SUM(distance_miles), 0),
       MAX(window_end),
       now()
FROM fleet_metrics
WHERE vehicle_id IN (SELECT DISTINCT vehicle_id FROM fleet_metrics_stage_alerts)
GROUP BY vehicle_id
ON CONFLICT (vehicle_id) DO UPDATE SET
    cumulative_idle_seconds   = EXCLUDED.cumulative_idle_seconds,
    cumulative_distance_miles = EXCLUDED.cumulative_distance_miles,
    last_window_end           = GREATEST(
        fleet_vehicle_state.last_window_end, EXCLUDED.last_window_end
    ),
    updated_at                = now()
"""


def make_sql_runner(spark):
    """Use the driver JVM's JDBC driver, matching the teammate's sink style."""
    jvm = spark.sparkContext._jvm
    jvm.java.lang.Class.forName("org.postgresql.Driver")

    def run_sql(statements):
        conn = jvm.java.sql.DriverManager.getConnection(PG_URL, PG_USER, PG_PASSWORD)
        st = None
        try:
            conn.setAutoCommit(False)
            st = conn.createStatement()
            for statement in statements:
                st.execute(statement)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            if st is not None:
                st.close()
            conn.close()

    return run_sql


def write_jdbc(df, table):
    (
        df.write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", table)
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "500")
        .mode("append")
        .save()
    )


def count_harsh_brakes(events):
    """Count speed drops >= HARSH_BRAKE_DROP_MPH between consecutive pings."""
    drops = F.zip_with(
        events,
        F.slice(events, 2, F.size(events) - 1),
        lambda previous, current: previous["speed_mph"] - current["speed_mph"],
    )
    flags = F.transform(
        drops,
        lambda drop: F.when(
            F.coalesce(drop, F.lit(0.0)) >= HARSH_BRAKE_DROP_MPH, 1
        ).otherwise(0),
    )
    return F.aggregate(flags, F.lit(0), lambda total, flag: total + flag).cast("int")


def build_alerts(metrics):
    speeding = metrics.filter(F.col("speeding_events") > 0).select(
        "vehicle_id",
        F.lit("SPEEDING").alias("alert_type"),
        F.when(
            F.col("max_speed_mph") >= F.lit(SPEED_LIMIT_MPH + 10.0), F.lit("CRITICAL")
        )
        .otherwise(F.lit("WARNING"))
        .alias("severity"),
        F.col("max_speed_mph").alias("speed_mph"),
        "mpg",
        F.lit(None).cast("double").alias("idle_seconds"),
        F.concat(
            F.lit("Max speed "),
            F.round("max_speed_mph", 1).cast("string"),
            F.lit(" mph exceeded the "),
            F.lit(str(int(SPEED_LIMIT_MPH))),
            F.lit(" mph limit"),
        ).alias("message"),
        F.col("window_end").alias("event_time"),
    )

    braking = metrics.filter(F.col("harsh_brake_events") > 0).select(
        "vehicle_id",
        F.lit("HARSH_BRAKING").alias("alert_type"),
        F.when(F.col("harsh_brake_events") >= 3, F.lit("CRITICAL"))
        .otherwise(F.lit("WARNING"))
        .alias("severity"),
        F.col("avg_speed_mph").alias("speed_mph"),
        "mpg",
        F.lit(None).cast("double").alias("idle_seconds"),
        F.concat(
            F.col("harsh_brake_events").cast("string"),
            F.lit(" harsh braking event(s) detected"),
        ).alias("message"),
        F.col("window_end").alias("event_time"),
    )

    idling = metrics.filter(F.col("idle_seconds") >= IDLE_ALERT_SECONDS).select(
        "vehicle_id",
        F.lit("IDLING").alias("alert_type"),
        F.when(F.col("idle_seconds") >= IDLE_ALERT_SECONDS * 2, F.lit("CRITICAL"))
        .otherwise(F.lit("WARNING"))
        .alias("severity"),
        F.lit(None).cast("double").alias("speed_mph"),
        "mpg",
        "idle_seconds",
        F.concat(
            F.lit("Vehicle idled for "),
            F.round("idle_seconds", 0).cast("string"),
            F.lit(" seconds in the last window"),
        ).alias("message"),
        F.col("window_end").alias("event_time"),
    )

    return speeding.unionByName(braking).unionByName(idling)


def process_batch(batch_df, batch_id, run_sql):
    if batch_df.isEmpty():
        return

    metrics = batch_df.select(
        "vehicle_id",
        "window_start",
        "window_end",
        "avg_speed_mph",
        "max_speed_mph",
        "idle_seconds",
        "speeding_events",
        "harsh_brake_events",
        "distance_miles",
        "fuel_gallons",
        "mpg",
        "event_count",
    ).persist()

    alerts = build_alerts(metrics).dropDuplicates(
        ["vehicle_id", "alert_type", "event_time"]
    )

    try:
        metric_count = metrics.count()
        alert_count = alerts.count()

        # Separate stage tables, so the teammate's staging table is untouched.
        run_sql(
            [
                "TRUNCATE TABLE fleet_metrics_stage_alerts",
                "TRUNCATE TABLE fleet_alerts_stage_alerts",
            ]
        )
        write_jdbc(metrics, "fleet_metrics_stage_alerts")
        if alert_count:
            write_jdbc(alerts, "fleet_alerts_stage_alerts")
            kafka_alerts = alerts.select(
                F.col("vehicle_id").cast("string").alias("key"),
                F.to_json(
                    F.struct(
                        F.col("vehicle_id"),
                        F.col("alert_type"),
                        F.col("severity"),
                        F.col("speed_mph"),
                        F.col("mpg"),
                        F.col("idle_seconds"),
                        F.col("message"),
                        F.col("event_time"),
                    )
                ).alias("value"),
            )
            (
                kafka_alerts.write
                .format("kafka")
                .mode("append")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                .option("topic", "fleet-alerts")
                .save()
            )

        run_sql(
            [
                METRICS_UPSERT,
                ALERTS_UPSERT,
                STATE_REFRESH,
                CUMULATIVE_REFRESH,
                "TRUNCATE TABLE fleet_metrics_stage_alerts",
                "TRUNCATE TABLE fleet_alerts_stage_alerts",
            ]
        )
        print(
            f"[alerts] batch {batch_id}: upserted {metric_count} metric row(s), "
            f"{alert_count} alert row(s)",
            flush=True,
        )
    except Exception:
        traceback.print_exc()
        raise
    finally:
        metrics.unpersist()


def parse_events(raw):
    """Normalise both clean-topic contracts into one mph/gph event stream."""
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), TELEMETRY_SCHEMA).alias("r")
        )
        .select("r.*")
        .withColumn("event_time", F.try_to_timestamp(F.col("ts")))
        .withColumn(
            "speed_mph",
            F.coalesce(F.col("speed_mph"), F.col("speed_kmh") * KMH_TO_MPH),
        )
        .withColumn(
            "fuel_gph",
            F.coalesce(F.col("fuel_flow_gph"), F.col("fuel_flow_lph") * LPH_TO_GPH),
        )
        .filter(
            F.col("vehicle_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("speed_mph").isNotNull()
            & (F.col("speed_mph") >= 0)
            & F.col("fuel_gph").isNotNull()
            & (F.col("fuel_gph") >= 0)
        )
        .withWatermark("event_time", WATERMARK_DELAY)
        .dropDuplicatesWithinWatermark(["vehicle_id", "event_time"])
    )


def build_windowed(parsed):
    events = F.sort_array(
        F.collect_list(
            F.struct(
                F.col("event_time").alias("event_time"),
                F.col("speed_mph").alias("speed_mph"),
            )
        )
    )

    return (
        parsed.groupBy(F.window("event_time", WINDOW_DURATION).alias("w"), "vehicle_id")
        .agg(
            F.sum(F.col("speed_mph") * (PING_INTERVAL / 3600.0)).alias(
                "distance_miles"
            ),
            F.sum(F.col("fuel_gph") * (PING_INTERVAL / 3600.0)).alias("fuel_gallons"),
            F.avg("speed_mph").alias("avg_speed_mph"),
            F.max("speed_mph").alias("max_speed_mph"),
            F.sum(
                F.when(
                    (F.col("speed_mph") < 1.0) & (F.col("ignition") == "ON"),
                    F.lit(PING_INTERVAL),
                ).otherwise(F.lit(0.0))
            ).alias("idle_seconds"),
            F.sum(F.when(F.col("speed_mph") > SPEED_LIMIT_MPH, 1).otherwise(0))
            .cast("int")
            .alias("speeding_events"),
            count_harsh_brakes(events).alias("harsh_brake_events"),
            F.count("*").cast("int").alias("event_count"),
        )
        .withColumn("window_start", F.col("w.start"))
        .withColumn("window_end", F.col("w.end"))
        .withColumn(
            "mpg",
            F.when(
                F.col("fuel_gallons") > 0.0001,
                F.round(F.col("distance_miles") / F.col("fuel_gallons"), 3),
            ),
        )
        .drop("w")
    )


def main():
    spark = (
        SparkSession.builder.appName("FleetAlertsRole6")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    run_sql = make_sql_runner(spark)
    run_sql(CREATE_STAGE_SQL)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = parse_events(raw)
    windowed = build_windowed(parsed)

    query = (
        windowed.writeStream.outputMode("update")
        .foreachBatch(lambda batch_df, batch_id: process_batch(batch_df, batch_id, run_sql))
        .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "alerts-v1"))
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    print(
        "Alerts query started: "
        f"topic={KAFKA_TOPIC} window={WINDOW_DURATION} "
        f"speed_limit={SPEED_LIMIT_MPH} idle_threshold={IDLE_ALERT_SECONDS} "
        f"harsh_drop={HARSH_BRAKE_DROP_MPH}",
        flush=True,
    )
    query.awaitTermination()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
