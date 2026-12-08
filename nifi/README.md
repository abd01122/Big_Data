# NiFi Flow - Fleet Telematics

Apache NiFi validates raw telematics records from Kafka, converts units, and publishes the results back to Kafka.

## Topics

| Direction | Topic |
|---|---|
| Input | `raw-fleet-telematics` |
| Output (valid records) | `clean-fleet-telematics` |
| Output (invalid records) | `dlq-fleet-telematics` |

Kafka broker (inside Docker): `kafka:29092`

## Validation rules

- `vehicle_id` is not null and not empty
- `ts` is not null and not empty (non-empty `ts` is not re-parsed here; malformed timestamps are dropped by Spark)
- `speed_kmh` is not null and `speed_kmh >= 0`
- `lat` is not null and `-90 <= lat <= 90`
- `lon` is not null and `-180 <= lon <= 180`
- `fuel_flow_lph` is not null and `fuel_flow_lph >= 0`

Records that break any of these rules, and messages that `QueryRecord` fails to process (`failure`), go to `dlq-fleet-telematics`.

Duplicate records and malformed non-empty `ts` values are not filtered in NiFi; missing/empty `ts` values are rejected.

## Unit conversions

| Raw field | Clean field | Conversion |
|---|---|---|
| `speed_kmh` | `speed_mph` | `speed_kmh * 0.621371`; no rounding |
| `fuel_flow_lph` | `fuel_flow_gph` | `fuel_flow_lph * 0.264172`; no rounding |

See `SCHEMA.md` in the `kafka` folder for message examples.

## How to run

1. Start the services: `docker compose up -d --build`
2. `kafka-init` creates `raw-fleet-telematics`, `clean-fleet-telematics`, `dlq-fleet-telematics`, `fleet-alerts`. Standalone topic setup is `kafka/create_topics.sh`.
3. Open the NiFi UI.
4. Add a Process Group and import `fleet_flow.json`.
5. Enable the controller services.
6. Start the Process Group.
