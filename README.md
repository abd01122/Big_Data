# Real-time Commercial Fleet Fuel Efficiency Monitor

Local end-to-end Big Data pipeline: simulated telematics → Kafka → NiFi → Kafka
→ Spark Structured Streaming → PostgreSQL.

## Architecture

```
producer.py
    │  JSON telemetry
    ▼
Kafka ── raw-fleet-telematics
    │
    ▼
Apache NiFi  (clean / validate / enrich)
    │
    ▼
Kafka ── clean-fleet-telematics
    │
    ▼
Apache Spark Structured Streaming
    ├── 1-minute tumbling-window MPG / distance / fuel / speed
    ├── cumulative idling time per vehicle
    └── speeding / harsh-braking / idling alerts
    │  JDBC
    ▼
PostgreSQL ── fleet_metrics, fleet_vehicle_state, fleet_alerts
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
.env.example         environment template (copy to .env)
db/init.sql          schema, staging tables and views
spark/Dockerfile     Spark image with the PostgreSQL JDBC driver
```

## Quick Start

```bash
# 1. Clone the repository
git clone https://github.com/abd01122/Big_Data.git
cd Big_Data

# 2. Switch to your assigned branch
git checkout feat/<your-role>

# 3. Create your local environment file (never commit it)
cp .env.example .env
#    then edit .env and replace every "change-me" value

# 4. Build and start the whole stack
docker compose up -d --build

# 5. Check that all services are healthy
docker compose ps
```

The first start downloads the images and builds the Spark image, so it can take
a few minutes. NiFi needs roughly 1–3 minutes before its UI responds.

## Service endpoints

| Service | Endpoint |
|---|---|
| Kafka (host clients) | `localhost:9092` |
| Kafka (containers) | `kafka:29092` |
| NiFi UI | <https://localhost:8443/nifi> |
| Spark UI | <http://localhost:8081> |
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

- Host ports that must be free: `9092`, `8443`, `8081`, `5432`.
- Secrets live only in your local `.env`, which is gitignored.
- Never commit credentials or machine-specific paths.
