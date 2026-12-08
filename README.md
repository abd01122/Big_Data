# Real-time Commercial Fleet Fuel Efficiency Monitor

Local end-to-end Big Data pipeline: simulated telematics → Kafka → NiFi → Kafka
→ Spark Structured Streaming → PostgreSQL.

## Architecture

```
simulator/simulator.py
    │  JSON telemetry
    ▼
Kafka ── raw-fleet-telematics
    │
    ▼
Apache NiFi  (validate / convert; invalid → dlq-fleet-telematics)
    │
    ▼
Kafka ── clean-fleet-telematics
    │
    ▼
Apache Spark Structured Streaming
    ├── 1-minute tumbling-window MPG / distance / fuel / speed
    ├── cumulative idling time per vehicle
    └── speeding / harsh-braking / idling alerts ──▶ Kafka ── fleet-alerts
    │  JDBC
    ▼
PostgreSQL ── fleet_metrics, fleet_vehicle_state, fleet_alerts
             views ── fleet_latest_metrics, fleet_cumulative_idle
```

Everything runs in Docker Compose. The only host requirement is Docker Desktop
with Compose v2.

## Team branches

| Role | Responsibility | Branch |
|---|---|---|
| 1 | Team Lead / DevOps | `main` |
| 2 | Data simulator | `feat/data-simulator` |
| 3 | Kafka setup | `feat/kafka-setup` |
| 4 | NiFi pipeline | `feat/nifi-pipeline` |
| 5 | Spark MPG metrics | `feat/spark-mpg` |
| 6 | Spark alerts | `feat/spark-alerts` |
| 7 | DB, dashboard & QA | `feat/db-dashboard-qa` |

Work only on your assigned branch and open a pull request into `main`.

## Repository layout

```
docker-compose.yml   Kafka (KRaft) + NiFi + PostgreSQL + Spark
docker-compose.roles.yml  Role 6/7 `spark-alerts` + `dashboard`
.env.example         environment template (copy to .env)
simulator/           telemetry simulator + Kaggle replay
kafka/               topic setup + schema + test tools
nifi/                `fleet_flow.json` validation/conversion flow
spark/               Spark image, MPG + alerts jobs
db/init.sql          schema, staging tables and views
dashboard/app.py     Streamlit dashboard (MPG, idle, speeding, braking, alerts)
scripts/start_roles_6_7.ps1  start Role 6/7
ROLES_6_7.md         Role 6/7 details
```

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/abd01122/Big_Data.git
cd Big_Data

# 2. Stay on `main`, or check out your assigned/review branch
#    (fresh clones are already on `main`; current integration work may be uncommitted)

# 3. Create your local environment file (never commit it)
cp .env.example .env
#    then edit .env and replace every "change-me" value

# 4. Build and start the whole stack
docker compose up -d --build

# 5. Check that all services are healthy
docker compose ps

# `kafka-init` created raw/clean/dlq/fleet-alerts.
# Standalone topic setup is `kafka/create_topics.sh`.
```

The first start downloads the images and builds the Spark image, so it can take
a few minutes. NiFi needs roughly 1–3 minutes before its UI responds.

## Run patched end-to-end

```powershell
# NiFi: add a process group, import `nifi/fleet_flow.json`, enable its 3
# controller services, start it. Topic name is `raw-fleet-telematics`.

powershell -ExecutionPolicy Bypass -File .\scripts\start_roles_6_7.ps1

# Simulator + dirty records; scenarios: normal, speeding, harsh_braking, long_idle
python simulator/simulator.py --bootstrap 127.0.0.1:9092 `
  --trucks 20 --dirty-rate 0.05 --scenario normal
```

- `speeding` uses **125 km/h**, about **77.7 mph**, above `SPEED_LIMIT_MPH=70`.
- NiFi exact conversion: `speed_kmh * 0.621371`; `fuel_flow_lph * 0.264172`; no NiFi rounding.
- Spark windowed outputs include `mpg`, `distance_miles`, `fuel_gallons`, `avg_speed_mph`, `max_speed_mph`, `idle_seconds`, `speeding_events`, `harsh_brake_events`.
- Alerts `SPEEDING`, `HARSH_BRAKING`, `IDLING` → PostgreSQL `fleet_alerts` + Kafka `fleet-alerts`.

## Service endpoints

| Service | Endpoint |
|---|---|
| Kafka (host clients) | `localhost:9092` |
| Kafka (containers) | `kafka:29092` |
| NiFi UI | <https://localhost:8443/nifi> |
| Spark UI | <http://localhost:8081> |
| Spark alerts UI | <http://localhost:8082> |
| Streamlit dashboard | <http://localhost:8502> |
| PostgreSQL | `localhost:5432` (db/user from `.env`) |

NiFi 2.x is HTTPS-only: accept the self-signed certificate warning. Log in with
`NIFI_USERNAME` / `NIFI_PASSWORD` from `.env`.

## Key commands

```bash
docker compose ps                 # container health
docker compose logs -f nifi       # follow one service's logs
docker compose logs -f spark
docker compose restart spark      # after editing spark/streaming_job.py
docker compose down               # stop, keep data
docker compose down -v            # stop and delete all data/volumes
```

`docker compose down -v` removes Kafka topics, PostgreSQL data, the NiFi flow
and Spark checkpoints. Use it only when you intentionally want a clean slate.

## Notes

- Host ports that must be free: `9092`, `8443`, `8081`, `8082`, `5432`, `8502`.
- Secrets live only in your local `.env`, which is gitignored.
- Never commit credentials or machine-specific paths.
