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

- `vehicle_id` is not null
- `speed_kmh >= 0`
- `-90 <= lat <= 90`
- `-180 <= lon <= 180`
- `fuel_flow_lph >= 0`

Records that break any of these rules, and messages that `QueryRecord` fails to process (`failure`), go to `dlq-fleet-telematics`.

Duplicate records and malformed `ts` values are not filtered yet.

## Unit conversions

| Raw field | Clean field | Conversion |
|---|---|---|
| `speed_kmh` | `speed_mph` | `speed_kmh * 0.621371` (1 decimal) |
| `fuel_flow_lph` | `fuel_flow_gph` | `fuel_flow_lph * 0.264172` (2 decimals) |

See `SCHEMA.md` in the `kafka` folder for message examples.

## How to run

1. Start the services: `docker compose up -d`
2. Open the NiFi UI.
3. Add a Process Group and import `fleet_flow.json`.
4. Enable the controller services.
5. Start the Process Group.
