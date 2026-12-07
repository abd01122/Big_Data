# Roles 6 & 7 — alerts/idle and dashboard/QA

This adds the role-6 and role-7 deliverables **without touching the teammates'
files**. In particular, these files are unchanged:

- `spark/streaming_job.py`, `spark/Dockerfile`
- `nifi/`, `kafka/`, `simulator/`
- `docker-compose.yml`, `db/init.sql`

## What was added

| File | Role | Purpose |
|---|---|---|
| `spark/alerts_job.py` | 6 | Separate Spark job: idle seconds, speeding, harsh braking, `fleet_alerts` |
| `dashboard/` | 7 | Streamlit dashboard reading PostgreSQL |
| `scripts/verify_roles_6_7.ps1` | 7 | End-to-end smoke test for both roles |
| `scripts/feed_clean_topic.py` | 7 | Deterministic test data for alerts (no NiFi needed) |
| `scripts/start_roles_6_7.ps1` | 6/7 | Starts the add-on with the running stack's real DB credentials/network |
| `scripts/stop_roles_6_7.ps1` | 6/7 | Stops the add-on without touching the main stack |
| `db/analytics.sql` | 7 | Analytical SQL queries |
| `docker-compose.roles.yml` | 6/7 | Add-on services: `spark-alerts` and `dashboard` |
| `ROLES_6_7.md` | 6/7 | This document |

`db/init.sql` is not modified: the alerts job creates its own staging tables
(`fleet_metrics_stage_alerts`, `fleet_alerts_stage_alerts`) when it starts.

## How it fits the teammate's code

The teammate's `spark/streaming_job.py` and this job both consume the same
`clean-fleet-telematics` topic. They write different columns:

- teammate: distance, fuel, MPG, average/max speed
- role 6: idle seconds, speeding events, harsh-brake events, `fleet_alerts`

The role-6 upsert only updates the alert columns on conflict, and the alert
job refreshes `fleet_vehicle_state` from `fleet_metrics`. The two jobs can run
together.

The parser accepts both clean-topic contracts:

- merged NiFi branch: `speed_mph`, `fuel_flow_gph`
- completed flow: `speed_kmh`, `fuel_flow_lph` (+ optional `harsh_brake`)

Harsh braking is calculated from consecutive speed drops, so it works with
either contract.

## Run

> **Stack conflict:** the clone uses the same container names and ports as
> `Big_Data_completed`. If the completed stack is already running, do not run
> `docker compose up` from this folder. Skip that step and start only the add-on:
> it uses distinct names (`fleet-spark-alerts`, `fleet-dashboard-roles`) and
> ports (8082, 8502), and it reads the already-running Postgres/Kafka. For a
> clean clone-only run, stop the completed stack first.
>
> The completed stack's own Spark job may also write alerts. The add-on upserts
> on `(vehicle_id, alert_type, event_time)`, so it may update matching live alert
> rows. Use the isolated test procedure below if the live database must not be
> touched.

Start the teammate's stack first (from `Big_Data`):

```powershell
docker compose up -d --build
docker compose ps
```

Then start the role-6/7 add-on with the launcher:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start_roles_6_7.ps1
docker logs -f fleet-spark-alerts
```

The launcher reads `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` and the
Docker network from the running `fleet-postgres` container. This matters here
because the currently running stack uses a non-default password and there is no
`.env` file. The launcher does not write or change `.env`.

If you prefer plain Compose, set those variables yourself first:

```powershell
$env:POSTGRES_DB = "fleet"
$env:POSTGRES_USER = "fleet"
$env:POSTGRES_PASSWORD = "<the running stack's password>"
$env:FLEET_NETWORK = "fleet-fuel-monitor_fleet-net"
docker compose -f docker-compose.roles.yml up -d --build
```

Endpoints:

- Dashboard: <http://localhost:8502>
- Alerts Spark UI: <http://localhost:8082>

By default the alerts job starts at the **latest** Kafka offset, so it does not
backfill the topic's history on first start. Set `KAFKA_STARTING_OFFSETS=earliest`
for a test topic that was filled before the job started.

Stop the add-on without touching the main stack:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\stop_roles_6_7.ps1
```

Run the QA script:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\verify_roles_6_7.ps1
```

## Test alerts without NiFi

This uses a **separate database and topic**, so the running pipeline's data is
not touched.

```powershell
# 1. Test database with the project schema
docker exec fleet-postgres psql -U fleet -d fleet -c "DROP DATABASE IF EXISTS fleet_roles_test WITH (FORCE);"
docker exec fleet-postgres psql -U fleet -d fleet -c "CREATE DATABASE fleet_roles_test;"
docker cp .\db\init.sql fleet-postgres:/tmp/roles_init.sql
docker exec fleet-postgres psql -U fleet -d fleet_roles_test -f /tmp/roles_init.sql

# 2. Test topic and deterministic messages
docker exec fleet-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --create --if-not-exists `
  --topic clean-fleet-telematics-test --partitions 1 --replication-factor 1
docker cp .\scripts\feed_clean_topic.py fleet-simulator:/tmp/feed_clean_topic.py
docker exec fleet-simulator python /tmp/feed_clean_topic.py `
  --bootstrap kafka:29092 --topic clean-fleet-telematics-test `
  --scenario all --window-seconds 10

# 3. Start the add-on against the test database/topic
docker compose -f docker-compose.roles.yml down
docker volume rm fleet-roles-6-7_spark_checkpoints_alerts 2>$null
$env:KAFKA_CLEAN_TOPIC = "clean-fleet-telematics-test"
$env:KAFKA_STARTING_OFFSETS = "earliest"
$env:WINDOW_DURATION = "10 seconds"
$env:WATERMARK_DELAY = "60 seconds"
$env:TRIGGER_INTERVAL = "5 seconds"
$env:IDLE_ALERT_SECONDS = "5"
$env:SPEED_LIMIT_MPH = "70"
$env:PING_INTERVAL_SECONDS = "1.0"
powershell -ExecutionPolicy Bypass -File .\scripts\start_roles_6_7.ps1 -PostgresDb fleet_roles_test

# 4. Verify the test database and dashboard
powershell -ExecutionPolicy Bypass -File .\scripts\verify_roles_6_7.ps1 -PostgresDb fleet_roles_test

# 5. Cleanup
powershell -ExecutionPolicy Bypass -File .\scripts\stop_roles_6_7.ps1
docker exec fleet-postgres psql -U fleet -d fleet -c "DROP DATABASE IF EXISTS fleet_roles_test WITH (FORCE);"
docker exec fleet-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --delete --topic clean-fleet-telematics-test
```

The feeder supports `--contract kmh` too, if you want to test the completed
flow's field names.

## Important data note

The add-on's Compose default is `SPEED_LIMIT_MPH=65`. The simulator's
`--scenario speeding` settles at 105 km/h, which is about 65.2 mph, so it does
produce a SPEEDING alert with the default. If you override the limit to 70, the
forced scenario will not exceed it; use `scripts/feed_clean_topic.py` (it sends
80 mph) or lower the limit.

The simulator's long-idle scenario lasts 330 pings (about 5.5 minutes), so the
default `IDLE_ALERT_SECONDS=60` is reached. Its braking state drops 20 km/h per
ping (about 12.4 mph), so the default `HARSH_BRAKE_DROP_MPH=10` is reached too.

The simulator itself is not modified.
