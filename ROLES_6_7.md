# Roles 6 & 7 — alerts/idle and dashboard

This adds the role-6 and role-7 deliverables while preserving teammate layouts.
The current shared integration also adds Kafka `fleet-alerts` output and creates
`dlq-fleet-telematics` / `fleet-alerts`; it does not remove teammate code.

## What was added

| File | Role | Purpose |
|---|---|---|
| `spark/alerts_job.py` | 6 | Separate Spark job: idle seconds, speeding, harsh braking, `fleet_alerts`, `fleet-alerts` |
| `dashboard/` | 7 | Streamlit dashboard reading PostgreSQL |
| `scripts/start_roles_6_7.ps1` | 6/7 | Starts the add-on with the running stack's real DB credentials/network |
| `scripts/stop_roles_6_7.ps1` | 6/7 | Stop helper; see shared-project note below |
| `db/analytics.sql` | 7 | Analytical SQL queries |
| `docker-compose.roles.yml` | 6/7 | Add-on services: `spark-alerts` and `dashboard` |
| `ROLES_6_7.md` | 6/7 | This document |

`db/init.sql` is patched only to remove two unused alert staging tables. The
alerts job creates `fleet_metrics_stage_alerts`, `fleet_alerts_stage_alerts`
when it starts.

## How it fits the teammate's code

The teammate's `spark/streaming_job.py` and this job both consume the same
`clean-fleet-telematics` topic. They write different columns:

- teammate: distance, fuel, MPG, average/max speed
- role 6: idle seconds, speeding events, harsh-brake events, `fleet_alerts`

The role-6 upsert only updates the alert columns on conflict, and the alert
job refreshes `fleet_vehicle_state` from `fleet_metrics`. The two jobs can run
together. `fleet_cumulative_idle` exposes cumulative idle from `fleet_vehicle_state`;
`fleet_latest_metrics` exposes latest per-vehicle windows.

The parser accepts both clean-topic contracts:

- merged NiFi branch: `speed_mph`, `fuel_flow_gph`
- completed flow: `speed_kmh`, `fuel_flow_lph`

Harsh braking is calculated from consecutive speed drops, so it works with
either contract.

## Run

> **Stack conflict:** if another fleet stack is already using the shared container
> names and ports (`9092`, `8443`, `8081`, `5432`, `8502`, `8082`), stop it
> first. If your main stack is already running, skip `docker compose up` and
> start only the add-on; it reads existing PostgreSQL/Kafka.
>
> The base Spark job may also write alerts. The add-on upserts
> on `(vehicle_id, alert_type, event_time)`, so it may update matching live alert
> rows. Test in a separate database/topic if live data must not be touched.

Start the teammate's stack first (from repository root):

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
Docker network from the running `fleet-postgres` container. It uses `.env` for
Compose project name when present; it does **not** write or change `.env`.

If you prefer plain Compose, set those variables yourself first:

```powershell
$env:POSTGRES_DB = "fleet"
$env:POSTGRES_USER = "fleet"
$env:POSTGRES_PASSWORD = "<the running stack's password>"
$env:FLEET_NETWORK = "fleet-fuel-team_fleet-net"   # `<COMPOSE_PROJECT_NAME>_fleet-net`; launcher can find this automatically
docker compose -f docker-compose.roles.yml up -d --build
```

Endpoints:

- Dashboard: <http://localhost:8502>
- Alerts Spark UI: <http://localhost:8082>

By default the alerts job starts at the **latest** Kafka offset, so it does not
backfill the topic's history on first start. Set `KAFKA_STARTING_OFFSETS=earliest`
for a test topic that was filled before the job started.

Stop only add-on containers; keep volumes. Because `COMPOSE_PROJECT_NAME`
may point at the shared project, do **not** run `docker compose -f
docker-compose.roles.yml down` blindly; it can `down` main services too.

```powershell
docker stop fleet-spark-alerts fleet-dashboard-roles
docker rm   fleet-spark-alerts fleet-dashboard-roles   # optional; no -v
```

## Verification

```powershell
docker compose ps
docker logs --tail 80 fleet-spark-alerts
```

Kafka:

```powershell
docker exec fleet-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --list
# Required: raw-fleet-telematics clean-fleet-telematics dlq-fleet-telematics fleet-alerts
```

PostgreSQL:

```powershell
docker exec fleet-postgres psql -U fleet -d fleet -c `
  "SELECT COUNT(*) FROM fleet_metrics; SELECT COUNT(*) FROM fleet_alerts;"
docker exec fleet-postgres psql -U fleet -d fleet -c `
  "SELECT alert_type, COUNT(*) FROM fleet_alerts GROUP BY alert_type ORDER BY alert_type;"
docker exec fleet-postgres psql -U fleet -d fleet -c `
  "SELECT * FROM fleet_latest_metrics LIMIT 5; SELECT * FROM fleet_cumulative_idle LIMIT 5;"
```

Dashboard health:

```powershell
curl http://localhost:8502/_stcore/health
```

Kafka `fleet-alerts` receives the same generated `SPEEDING`, `HARSH_BRAKING`,
and `IDLING` JSON alerts inserted into `fleet_alerts`.

## Important data note

Compose's `SPEED_LIMIT_MPH` fallback is `65`; `.env.example` uses `70`, and a
local `.env` can override it. The simulator's `--scenario speeding` settles at
**125 km/h**, about **77.7 mph**, so it exceeds `SPEED_LIMIT_MPH=70` and produces
a `SPEEDING` alert. Random speeding trips use `115–130 km/h`. Speeding only needs
to exceed whichever `SPEED_LIMIT_MPH` is configured.

The simulator's long-idle scenario lasts 330 pings (about 5.5 minutes), so the
default `IDLE_ALERT_SECONDS=60` is reached. Its braking state drops 20 km/h per
ping (about 12.4 mph), so the default `HARSH_BRAKE_DROP_MPH=10` is reached too.

The simulator's `speeding` scenario uses `125 km/h`; NiFi conversion is
`speed_kmh * 0.621371`, and `fuel_flow_lph * 0.264172`, with no rounding in
NiFi.
