# Real-time Commercial Fleet Fuel Efficiency Monitor

A local Big Data pipeline that simulates commercial-fleet telematics and
computes rolling fuel-efficiency metrics and driver alerts in real time.

```
producer.py
    │  JSON telemetry
    ▼
Kafka  raw-fleet-telematics
    │
    ▼
Apache NiFi  (clean / validate / enrich)
    │
    ▼
Kafka  clean-fleet-telematics
    │
    ▼
Apache Spark Structured Streaming
    ├── 1-minute tumbling-window MPG / distance / fuel / speed
    ├── cumulative idling time per vehicle
    └── speeding / harsh-braking / idling alerts
    │  JDBC
    ▼
PostgreSQL  fleet_metrics, fleet_vehicle_state, fleet_alerts
```

## Verified environment

This project was scaffolded against the following machine (Phase 1 audit):

| Component | Verified value |
|---|---|
| Docker Desktop | 29.9.1, Compose v5.6.0, WSL 2 backend (kernel `6.18.33.2-microsoft-standard-WSL2`) |
| WSL | 2.7.11.0; `kali-linux`, `Ubuntu`, `docker-desktop` |
| Java | JDK 17.0.17 at `C:\Users\abdel\.jdks\ms-17.0.17` (`JAVA_HOME`) — **JDK 24 is first on PATH** |
| Python | 3.10.11 at `C:\Users\abdel\AppData\Local\Python\pythoncore-3.10-64\python.exe` |
| Apache Spark | 4.0.1, Scala 2.13.16, Hadoop 3.4.1 at `C:\Spark\spark-4.0.1-bin-hadoop3` |
| Hadoop | `C:\hadoop\bin\winutils.exe` exists, but `HADOOP_HOME` was unset |
| Free ports | 9092, 8443, 8080, 8081, 5432 (Oracle uses 1521 only) |
| Docker resources | 8 CPUs, 7.7 GB RAM; C: 24.2 GB free, F: 158 GB free |

> **Docker CLI PATH:** `%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin`
> was added to the user PATH during setup. Open a **new** terminal before
> using `docker`. In the current terminal you can use:
> ```powershell
> $env:PATH += ";$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin"
> ```

## Why Spark runs in Docker

The host has a working local Spark 4.0.1, but:

- plain `java` is JDK **24**, while Spark 4.0.1 targets JDK 17/21
  (`JAVA_HOME` saves `spark-submit`, but it is easy to get wrong);
- `HADOOP_HOME` is unset and there is no `hadoop.dll` beside `winutils.exe`;
- the Kafka connector and PostgreSQL JDBC jars are not installed locally.

Running Spark in the Compose stack avoids all three issues and makes the whole
pipeline reproducible with one command. A local-Spark fallback is documented at
the end of this file.

## Project structure

```
.
├── docker-compose.yml        Kafka (KRaft) + NiFi + PostgreSQL + Spark
├── .env                      local credentials / tuning (dev only)
├── db/
│   └── init.sql              tables, indexes, staging tables, views
├── producer/
│   ├── producer.py           fleet telematics simulator -> raw Kafka topic
│   ├── bridge_raw_to_clean.py temporary raw -> clean bridge for testing
│   ├── check_db.py           PostgreSQL verification helper
│   ├── requirements.txt      kafka-python-ng, psycopg2-binary, pyspark
│   └── venv/                 Python 3.10 virtual environment
├── spark/
│   ├── Dockerfile            Spark image with the PostgreSQL JDBC driver on the
│   │                         JVM system classpath
│   └── streaming_job.py      Structured Streaming metrics + alerts
├── nifi/
│   ├── setup_flow.py         creates the NiFi flow through the REST API
│   └── README.md             manual NiFi flow guide and troubleshooting
└── README.md
```

## 1. Start the stack

If `.env` does not exist yet, create it from the template and change the
passwords:

```powershell
Copy-Item .env.example .env
```

Make sure Docker Desktop is running, then open a new PowerShell terminal:

```powershell
Set-Location "F:\College\3rd year\Big Data\project"
docker compose up -d --build
docker compose ps
```

The first run pulls four base images, builds the small `fleet-spark:4.0.1`
image (it adds the PostgreSQL JDBC driver to `/opt/spark/jars`), and can take
several minutes. Kafka creates the topics automatically via the `kafka-init`
one-shot container.

Wait until `fleet-kafka` and `fleet-postgres` are `healthy`, and `fleet-nifi`
finishes starting (it can take 1–3 minutes).

```powershell
docker compose logs -f kafka
docker compose logs -f nifi
docker compose logs -f spark
```

If `docker` is still not recognized, use the full CLI path for this session:

```powershell
$docker = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin\docker.exe"
& $docker compose up -d
& $docker compose ps
```

### Service endpoints

| Service | URL / endpoint | Credentials |
|---|---|---|
| Kafka (host clients) | `127.0.0.1:9092` | — |
| Kafka (containers) | `kafka:29092` | — |
| NiFi UI | <https://localhost:8443/nifi> | `NIFI_USERNAME` / `NIFI_PASSWORD` from `.env` |
| Spark UI | <http://localhost:8081> | — |
| PostgreSQL | `localhost:5432`, db `fleet` | `POSTGRES_USER` / `POSTGRES_PASSWORD` from `.env` |

Credentials come from your local `.env` (copy `.env.example` and change the
values). Never commit `.env`.

## 2. Configure the NiFi flow

NiFi is the cleaning/enrichment stage between the two Kafka topics. Create the
flow through the REST API:

```powershell
Set-Location "F:\College\3rd year\Big Data\project"
.\producer\venv\Scripts\python.exe .\nifi\setup_flow.py
```

The script is idempotent and creates:

```
ConsumeKafka(raw-fleet-telematics)
    -> UpdateRecord  (adds pipeline_stage / nifi_processed_at)
    -> PublishKafka(clean-fleet-telematics)
```

Failures are routed to a `LogFailures` processor. NiFi 2.x is HTTPS-only; the
UI is <https://localhost:8443/nifi>. Manual recreation steps and
troubleshooting are in [`nifi/README.md`](nifi/README.md).

To test only the Spark → PostgreSQL half without NiFi, the temporary bridge is
still available:

```powershell
.\producer\venv\Scripts\python.exe .\producer\bridge_raw_to_clean.py
```

Stop the bridge once the NiFi flow is running, otherwise each raw event is
published to `clean-fleet-telematics` twice.

## 3. Set up the Python producer

The venv was created with Python 3.10.11. To recreate it:

```powershell
Set-Location "F:\College\3rd year\Big Data\project"
& "C:\Users\abdel\AppData\Local\Python\pythoncore-3.10-64\python.exe" -m venv .\producer\venv
.\producer\venv\Scripts\python.exe -m pip install --upgrade pip
.\producer\venv\Scripts\python.exe -m pip install -r .\producer\requirements.txt
```

Activate it (optional) or call its Python directly:

```powershell
.\producer\venv\Scripts\Activate.ps1
# If PowerShell blocks the activation script:
#   Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

Run the simulator:

```powershell
Set-Location "F:\College\3rd year\Big Data\project"
.\producer\venv\Scripts\python.exe .\producer\producer.py
```

Defaults: 6 vehicles, one tick per second, topic `raw-fleet-telematics`.
Useful options:

```powershell
.\producer\venv\Scripts\python.exe .\producer\producer.py --vehicles 10 --interval 0.5
.\producer\venv\Scripts\python.exe .\producer\producer.py --count 60
```

Each vehicle normally drives with realistic acceleration, braking, speed and
fuel consumption. Every tick there is a small (0.5%) chance the vehicle parks
for a random 90–180 seconds, emitting `speed_mph = 0` and a growing
`idle_seconds`. That is what makes the `IDLING` alert reachable; with the
default `IDLE_ALERT_SECONDS=60`, leave the producer running for a few minutes
and some vehicles will cross the threshold.

### Telemetry contract

```json
{
  "vehicle_id": "TRK-001",
  "event_time": "2026-12-05T10:15:30.123Z",
  "speed_mph": 62.5,
  "engine_rpm": 1687.5,
  "fuel_level_pct": 71.2,
  "fuel_used_gallons": 0.0123,
  "distance_miles": 0.0174,
  "odometer_miles": 12345.678,
  "idle_seconds": 0,
  "hard_brake": false,
  "latitude": 30.0444,
  "longitude": 31.2357
}
```

## 4. Verify the pipeline

### Kafka topics

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --list
```

Expected:

```
clean-fleet-telematics
raw-fleet-telematics
```

Consume a few raw messages:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic raw-fleet-telematics `
  --from-beginning --max-messages 3
```

Consume a few cleaned messages (after the NiFi flow is running):

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server localhost:9092 `
  --topic clean-fleet-telematics `
  --from-beginning --max-messages 3
```

### PostgreSQL

```powershell
docker compose exec postgres psql -U fleet -d fleet -c "\dt"
docker compose exec postgres psql -U fleet -d fleet -c "SELECT COUNT(*) FROM fleet_metrics;"
docker compose exec postgres psql -U fleet -d fleet -c "SELECT COUNT(*) FROM fleet_alerts;"
```

Rolling MPG per vehicle:

```powershell
docker compose exec postgres psql -U fleet -d fleet -c @"
SELECT vehicle_id, window_end, mpg, distance_miles, fuel_gallons
FROM fleet_latest_metrics
ORDER BY vehicle_id;
"@
```

Cumulative idling:

```powershell
docker compose exec postgres psql -U fleet -d fleet -c @"
SELECT vehicle_id, cumulative_idle_minutes, last_window_end
FROM fleet_cumulative_idle;
"@
```

Alerts by type:

```powershell
docker compose exec postgres psql -U fleet -d fleet -c @"
SELECT alert_type, COUNT(*)
FROM fleet_alerts
GROUP BY alert_type
ORDER BY alert_type;
"@
```

Or use the helper script:

```powershell
.\producer\venv\Scripts\python.exe .\producer\check_db.py
```

### Spark

- UI: <http://localhost:8081>
- Logs: `docker compose logs -f spark`
- The first start resolves the Kafka connector through `--packages` into the
  `spark_ivy` volume; later starts reuse it. The PostgreSQL JDBC driver is
  already baked into `fleet-spark:4.0.1` at `/opt/spark/jars`.
- The job uses a **30-second watermark** and 1-minute tumbling windows. A
  window is written after its end time is 30 seconds behind the newest event,
  so keep the producer running for at least a couple of minutes and expect a
  short intentional delay.

### Tuning knobs

All of these live in `.env` and are passed to the Spark container:

| Variable | Default | Meaning |
|---|---|---|
| `SPEED_LIMIT_MPH` | `70` | Speed above which a `SPEEDING` alert is emitted |
| `IDLE_ALERT_SECONDS` | `60` | Cumulative idle seconds that trigger an `IDLING` alert |
| `WINDOW_DURATION` | `1 minute` | Tumbling window length for `fleet_metrics` |
| `WATERMARK_DELAY` | `30 seconds` | How long Spark waits for late data before emitting a window |
| `IDLE_WINDOW_DURATION` | `2 minutes` | Window used for cumulative idle / idling alerts |

After changing any of them, recreate Spark so it picks up the new environment:

```powershell
docker compose up -d --force-recreate spark
```

If you also changed the job's output schema, clear the checkpoint first:

```powershell
docker compose run --rm --no-deps --entrypoint sh spark -c "rm -rf /tmp/spark-checkpoints/*"
```

## 5. Shutdown

Keep data (Kafka, PostgreSQL, NiFi flow, Spark checkpoints):

```powershell
docker compose down
```

Delete everything, including database data and Spark checkpoints:

```powershell
docker compose down -v
```

> `down -v` is destructive. It is required to re-run `db/init.sql` or to reset
> a Spark checkpoint after changing the streaming schema.

## Data model

| Table | Purpose |
|---|---|
| `fleet_metrics` | One row per vehicle per 1-minute window: distance, fuel, MPG, average/max speed, idle seconds, speeding/harsh-brake counts, cumulative idle snapshot |
| `fleet_vehicle_state` | Running cumulative idle seconds and distance per vehicle |
| `fleet_alerts` | Speeding, harsh-braking and idling alerts with severity, message and event time |
| `fleet_metrics_stage` | Transient JDBC staging table for idempotent metric upserts |
| `fleet_alerts_stage_event` | Transient staging table for speeding/harsh-braking alerts |
| `fleet_alerts_stage_idle` | Transient staging table for idling alerts |
| `fleet_latest_metrics` | View: latest window per vehicle |
| `fleet_cumulative_idle` | View: cumulative idling in seconds and minutes |

The streaming job uses `INSERT ... ON CONFLICT` so retried micro-batches do not
create duplicate windows or alerts. Cumulative idling is recomputed from
`fleet_metrics` after each batch, which keeps it idempotent.

## Troubleshooting

### `docker: The term 'docker' is not recognized`

Open a new terminal (the PATH change applies to new sessions), or use:

```powershell
& "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin\docker.exe" compose ps
```

Also make sure Docker Desktop is running.

### NiFi UI does not load

NiFi needs 1–3 minutes and 2 GB of heap. Check:

```powershell
docker compose logs -f nifi
```

Look for `NiFi running with PID`. The certificate is self-signed; accept the
browser warning. NiFi 2.x does not support plain HTTP.

### `clean-fleet-telematics` stays empty

The NiFi flow is not configured or not started. Follow
[`nifi/README.md`](nifi/README.md), or run the temporary bridge:

```powershell
.\producer\venv\Scripts\python.exe .\producer\bridge_raw_to_clean.py
```

### Spark keeps restarting

Check the logs:

```powershell
docker compose logs --tail 200 spark
```

Common causes:

- no internet access while `--packages` downloads the Kafka connector;
- `ClassNotFoundException: org.postgresql.Driver` means the custom Spark image
  is missing its JDBC jar; rebuild it with
  `docker compose build --no-cache spark` and recreate the service;
- stale checkpoint after changing the job schema — reset with
  `docker compose down -v`, or delete `/tmp/spark-checkpoints/*` in the
  container;
- not enough Docker memory. NiFi is capped at 2 GB heap, Spark at 1 GB; Docker
  currently has 7.7 GB.

Restart Spark after editing `streaming_job.py`:

```powershell
docker compose restart spark
```

### Reset only the database

```powershell
docker compose stop postgres
docker compose rm -f postgres
docker volume rm fleet-fuel-monitor_pgdata
docker compose up -d postgres
```

### Port already in use

Change the host-side ports in `docker-compose.yml` (for example `9093:9092`)
or stop the conflicting service. The audited ports 9092, 8443, 8080, 8081 and
5432 were free; Oracle only uses 1521.

## Optional: run the Spark job with local Spark

The Dockerized Spark service is recommended. If you prefer the local Spark
4.0.1 installation, make sure JDK 17 and Hadoop are first on PATH:

```powershell
Set-Location "F:\College\3rd year\Big Data\project"

$env:JAVA_HOME = "C:\Users\abdel\.jdks\ms-17.0.17"
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"

$env:KAFKA_BOOTSTRAP_SERVERS = "127.0.0.1:9092"
$env:KAFKA_CLEAN_TOPIC = "clean-fleet-telematics"
$env:POSTGRES_URL = "jdbc:postgresql://127.0.0.1:5432/fleet"
$env:POSTGRES_USER = "fleet"
$env:POSTGRES_PASSWORD = "<POSTGRES_PASSWORD from .env>"
$env:CHECKPOINT_DIR = "F:\College\3rd year\Big Data\project\spark\checkpoints"

# The raw JDBC calls in streaming_job.py use Class.forName/DriverManager, so
# the driver must be on Spark's system classpath, not only in --packages.
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
Invoke-WebRequest `
  -Uri "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar" `
  -OutFile "C:\Spark\spark-4.0.1-bin-hadoop3\jars\postgresql-42.7.4.jar"

& "C:\Spark\spark-4.0.1-bin-hadoop3\bin\spark-submit.cmd" `
  --master "local[2]" `
  --driver-memory 1g `
  --conf spark.ui.port=8081 `
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1" `
  .\spark\streaming_job.py
```

If Windows Hadoop native-library errors appear, use the Dockerized Spark
service instead; it avoids `winutils.exe` / `hadoop.dll` entirely.

## Notes

- The credentials in `.env` are for local development only.
- Kafka retains messages for 24 hours (`KAFKA_LOG_RETENTION_HOURS=24`).
- Spark checkpoints live in the `spark_checkpoints` Docker volume. Deleting
  the volume resets the streaming state.
- NiFi flow state lives in `nifi_conf` / `nifi_data`; `docker compose down -v`
  deletes it.
