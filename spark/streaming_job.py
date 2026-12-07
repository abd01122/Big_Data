import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# env vars from docker compose
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC = os.environ.get("KAFKA_CLEAN_TOPIC", "clean-fleet-telematics")
WINDOW = os.environ.get("WINDOW_DURATION", "1 minute")
WATERMARK = os.environ.get("WATERMARK_DELAY", "30 seconds")
TRIGGER = os.environ.get("TRIGGER_INTERVAL", "10 seconds")
CHECKPOINT = os.path.join(os.environ.get("CHECKPOINT_DIR", "/tmp/spark-checkpoints"), "mpg")
PING_SECONDS = float(os.environ.get("PRODUCE_INTERVAL_SECONDS", "1.0"))
DEBUG_PRINT = os.environ.get("DEBUG_PRINT", "false").lower() == "true"

PG_URL = os.environ.get("POSTGRES_URL", "jdbc:postgresql://postgres:5432/fleet")
PG_USER = os.environ.get("POSTGRES_USER", "fleet")
PG_PASS = os.environ.get("POSTGRES_PASSWORD", "fleetpass")

# schema for kafka messages (check field names with nifi later)
SCHEMA = StructType([
    StructField("vehicle_id", StringType()),
    StructField("ts", StringType()),
    StructField("timestamp", StringType()),
    StructField("speed_mph", DoubleType()),
    StructField("fuel_flow_gph", DoubleType()),
])


def build_mpg(events, window=WINDOW, ping_seconds=PING_SECONDS):
    # convert ping interval to hours then sum distance and fuel
    hours = ping_seconds / 3600.0
    return (
        events
        .groupBy(F.window("event_time", window), "vehicle_id")
        .agg(
            F.coalesce(F.sum(F.col("speed_mph") * hours), F.lit(0.0)).alias("distance_miles"),
            F.coalesce(F.sum(F.col("fuel_flow_gph") * hours), F.lit(0.0)).alias("fuel_gallons"),
            F.avg("speed_mph").alias("avg_speed_mph"),
            F.max("speed_mph").alias("max_speed_mph"),
        )
        .withColumn(
            "mpg",
            F.when(F.col("fuel_gallons") > 0, F.col("distance_miles") / F.col("fuel_gallons")),
        )
        .select(
            "vehicle_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "distance_miles",
            "fuel_gallons",
            "mpg",
            "avg_speed_mph",
            "max_speed_mph",
        )
    )


# upsert stage rows into fleet_metrics
UPSERT_METRICS_SQL = """
INSERT INTO fleet_metrics
    (vehicle_id, window_start, window_end, distance_miles, fuel_gallons,
     mpg, avg_speed_mph, max_speed_mph)
SELECT vehicle_id, window_start, window_end, distance_miles, fuel_gallons,
       mpg, avg_speed_mph, max_speed_mph
FROM fleet_metrics_stage
ON CONFLICT (vehicle_id, window_start, window_end) DO UPDATE SET
    distance_miles = EXCLUDED.distance_miles,
    fuel_gallons   = EXCLUDED.fuel_gallons,
    mpg            = EXCLUDED.mpg,
    avg_speed_mph  = EXCLUDED.avg_speed_mph,
    max_speed_mph  = EXCLUDED.max_speed_mph
"""

# update vehicle totals table
REFRESH_VEHICLE_STATE_SQL = """
INSERT INTO fleet_vehicle_state
    (vehicle_id, cumulative_idle_seconds, cumulative_distance_miles, last_window_end, updated_at)
SELECT
    vehicle_id,
    COALESCE(SUM(idle_seconds), 0)   AS cumulative_idle_seconds,
    COALESCE(SUM(distance_miles), 0) AS cumulative_distance_miles,
    MAX(window_end)                  AS last_window_end,
    now()
FROM fleet_metrics
WHERE vehicle_id IN (SELECT DISTINCT vehicle_id FROM fleet_metrics_stage)
GROUP BY vehicle_id
ON CONFLICT (vehicle_id) DO UPDATE SET
    cumulative_idle_seconds   = EXCLUDED.cumulative_idle_seconds,
    cumulative_distance_miles = EXCLUDED.cumulative_distance_miles,
    last_window_end           = EXCLUDED.last_window_end,
    updated_at                = now()
"""


def main():
    spark = (
        SparkSession.builder
        .appName("fleet-rolling-mpg")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    jvm = spark.sparkContext._jvm
    jvm.java.lang.Class.forName("org.postgresql.Driver")

    # run sql statements in one transaction
    def run_transaction(statements):
        conn = jvm.java.sql.DriverManager.getConnection(PG_URL, PG_USER, PG_PASS)
        st = None
        try:
            conn.setAutoCommit(False)
            st = conn.createStatement()
            for sql in statements:
                st.execute(sql)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            if st is not None:
                st.close()
            conn.close()

    # read from kafka
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # parse json and drop bad rows
    events = (
        raw
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("event_time", F.try_to_timestamp(F.coalesce("ts", "timestamp")))
        .filter(
            F.col("vehicle_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("speed_mph").isNotNull()
            & (F.col("speed_mph") >= 0)
            & F.col("fuel_flow_gph").isNotNull()
            & (F.col("fuel_flow_gph") >= 0)
        )
        .withWatermark("event_time", WATERMARK)
    )

    mpg = build_mpg(events)

    # write each micro batch to postgres
    def write_batch(batch_df, batch_id):
        batch_df.persist()
        try:
            n = batch_df.count()
            print(f"[mpg] batch {batch_id}: {n} rows")
            if n == 0:
                return
            if DEBUG_PRINT:
                batch_df.orderBy("vehicle_id", "window_start").show(20, truncate=False)

            run_transaction(["TRUNCATE fleet_metrics_stage"])
            (
                batch_df.write
                .format("jdbc")
                .option("url", PG_URL)
                .option("dbtable", "fleet_metrics_stage")
                .option("user", PG_USER)
                .option("password", PG_PASS)
                .option("driver", "org.postgresql.Driver")
                .mode("append")
                .save()
            )
            run_transaction([UPSERT_METRICS_SQL, REFRESH_VEHICLE_STATE_SQL])
        finally:
            batch_df.unpersist()

    query = (
        mpg.writeStream
        .outputMode("update")
        .foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=TRIGGER)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()