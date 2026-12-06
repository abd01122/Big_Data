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
Raw telematics pings emitted by the vehicle simulator (may include dirty/malformed records for NiFi filtering).

    {
      "vehicle_id": "TRUCK-01",
      "timestamp": "2026-12-06T12:00:00Z",
      "latitude": 30.0444,
      "longitude": 31.2357,
      "speed_mph": 58.5,
      "rpm": 1950,
      "fuel_flow_gph": 4.5,
      "ignition_on": true
    }

### 2. `clean-fleet-telematics`
Validated and normalized records published by Apache NiFi after filtering invalid/null payloads.
- Non-null `vehicle_id` and valid ISO-8601 `timestamp`
- Valid ranges for `speed_mph` (>= 0), `rpm` (>= 0), `fuel_flow_gph` (>= 0), and GPS coordinates

### 3. `dlq-fleet-telematics` (Dead-Letter Topic)
Invalid or unparseable records routed by NiFi for inspection and troubleshooting.

### 4. `fleet-alerts`
Rule-based alerts (`SPEEDING`, `HARSH_BRAKING`, `IDLING`) matching `db/init.sql`.

    {
      "vehicle_id": "TRUCK-01",
      "alert_type": "SPEEDING",
      "severity": "WARNING",
      "speed_mph": 78.0,
      "mpg": 6.2,
      "idle_seconds": 0.0,
      "message": "Speed exceeded 70 mph limit",
      "event_time": "2026-12-06T12:00:05Z"
    }

## Operations Commands
- **Create topics:** `docker exec -i fleet-kafka bash < kafka/create_topics.sh`
- **Monitor consumer lag:** `docker exec -i fleet-kafka bash < kafka/lag_monitor.sh`
