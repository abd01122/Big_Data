# Kafka Topics & Schema Documentation

## Connection Endpoints
- **Host clients (Python simulator / test consumer):** `127.0.0.1:9092`
- **Docker internal clients (NiFi / Spark):** `kafka:29092`
- **Cluster mode:** Apache Kafka 3.9.1 (KRaft, no Zookeeper)

## Topics Summary

| Topic | Partitions | Replication | Retention | Partition Key | Producer | Consumer |
|---|---:|---:|---|---|---|---|
| `raw-fleet-telematics` | 3 | 1 | 24h | `vehicle_id` | Data Simulator (#2) | Apache NiFi (#4) |
| `clean-fleet-telematics` | 3 | 1 | 24h | `vehicle_id` | Apache NiFi (#4) | Spark Streaming (#5, #6) |
| `dlq-fleet-telematics` | 3 | 1 | 24h | `vehicle_id` | Apache NiFi (#4) | QA / Debugging (#3, #7) |
| `fleet-alerts` | 3 | 1 | 24h | `vehicle_id` | Spark Alerts (#6) | Downstream / QA |

> Using `vehicle_id` as the Kafka message key guarantees per-vehicle event ordering within each partition.

## Message Schemas (JSON)

### 1. `raw-fleet-telematics`
Raw telematics pings emitted by `simulator.py` (`TRK-001`..`TRK-020`) or `replay_kaggle.py` (`VED-xxxx`). Includes ~3% dirty records (`speed_kmh: null` or `< 0`, `lat: 999.0`, missing `fuel_flow_lph`, or duplicates) for NiFi validation.

    {
      "vehicle_id": "TRK-001",
      "ts": "2026-12-06T12:00:00Z",
      "lat": 30.044412,
      "lon": 31.235705,
      "speed_kmh": 68.5,
      "rpm": 2027,
      "fuel_flow_lph": 15.28,
      "ignition": "ON"
    }

### 2. `clean-fleet-telematics`
Validated and unit-normalized records published by Apache NiFi after filtering invalid/null payloads and converting metric units (`km/h`, `L/h`) to imperial units (`mph`, `gallons`) for Spark/PostgreSQL (`db/init.sql`). Conversion factors are `0.621371` for `speed_kmh → speed_mph` and `0.264172` for `fuel_flow_lph → fuel_flow_gph`, with no NiFi rounding.
- Non-null + non-empty `vehicle_id`
- Non-null + non-empty `ts`; malformed non-empty `ts` is not independently re-parsed by NiFi and may be dropped by Spark
- `speed_kmh` present + `>= 0`, `fuel_flow_lph` present + `>= 0`
- `lat`, `lon` present + in range `-90 <= lat <= 90`, `-180 <= lon <= 180`
- Numeric type conversion must succeed; failures route to `dlq` when `QueryRecord` can route the original record

> **Note:** field names change between raw and clean. `speed_kmh` becomes `speed_mph` and `fuel_flow_lph` becomes `fuel_flow_gph`. Spark must read the clean names, otherwise it gets `null` silently.

| Raw field | Clean field | Conversion |
|---|---|---|
| `speed_kmh` | `speed_mph` | `speed_kmh * 0.621371`; no rounding |
| `fuel_flow_lph` | `fuel_flow_gph` | `fuel_flow_lph * 0.264172`; no rounding |

    {
      "vehicle_id": "TRK-001",
      "ts": "2026-12-07T12:00:05Z",
      "lat": 30.044400,
      "lon": 31.235700,
      "speed_mph": 55.2,
      "rpm": 2100,
      "fuel_flow_gph": 4.85,
      "ignition": "ON"
    }

**Message format:** each message on `clean-fleet-telematics` is a single JSON object (one per line, no array wrapper), keyed by `vehicle_id`. With `include-zero-record-flowfiles=false`, `QueryRecord` does not emit extra empty outputs. Consumers should still ignore empty or unparseable messages on topics containing older test data. Duplicate records and malformed non-empty `ts` values are not filtered in NiFi; missing/empty `ts` values are rejected. `fleet_alerts` rows are deduplicated by `(vehicle_id, alert_type, event_time)`, `fleet_metrics` by `(vehicle_id, window_start, window_end)`.

### 3. `dlq-fleet-telematics` (Dead-Letter Topic)
Invalid, out-of-range, or unparseable records routed by NiFi for inspection and troubleshooting.

### 4. `fleet-alerts`
Rule-based alerts (`SPEEDING`, `HARSH_BRAKING`, `IDLING`) matching `db/init.sql`, published by `spark-alerts` to `fleet-alerts`. Fields are `vehicle_id`, `alert_type`, `severity`, `speed_mph`, `mpg`, `idle_seconds`, `message`, `event_time`. Spark `to_json` omits null-valued keys in JSON; PostgreSQL `fleet_alerts` retains them as `NULL`.

    {
      "vehicle_id": "TRK-001",
      "alert_type": "SPEEDING",
      "severity": "WARNING",
      "speed_mph": 78.0,
      "mpg": 6.2,
      "idle_seconds": 0.0,
      "message": "Speed exceeded 70 mph limit",
      "event_time": "2026-12-06T12:00:05Z"
    }

## Operations Commands
`docker compose up -d` runs `kafka-init`, which creates all four topics. `kafka/create_topics.sh`, `kafka/lag_monitor.sh` are UTF-8 no-BOM + LF. PowerShell `Get-Content` piping can append `\r`, so `tr -d '\r'` remains useful before piping into Linux `bash`.

- **Create topics (standalone):** `Get-Content -Raw kafka/create_topics.sh | docker exec -i fleet-kafka bash -c "tr -d '\r' | bash"`
- **Monitor consumer lag:** `Get-Content -Raw kafka/lag_monitor.sh | docker exec -i fleet-kafka bash -c "tr -d '\r' | bash"`
