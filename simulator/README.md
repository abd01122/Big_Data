# Fleet Telematics Simulator

Publishes JSON truck pings to the Kafka topic `raw-fleet-telematics`.

## Install and run

```
cd simulator
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python simulator.py --trucks 20
```

Defaults: Kafka at `localhost:9092` (inside Docker use `kafka:29092`), 20 trucks, 1 ping per second.

## Options

| Option | Default | Meaning |
|---|---|---|
| `--bootstrap` | localhost:9092 | Kafka address |
| `--topic` | raw-fleet-telematics | Output topic |
| `--trucks` | 20 | Number of trucks |
| `--interval` | 1.0 | Seconds between rounds of pings |
| `--dirty-rate` | 0.03 | Share of records corrupted on purpose |
| `--scenario` | normal | Forces an alert on TRK-001: `speeding`, `long_idle`, `harsh_braking` |
| `--idle-ticks` | 330 | Length of the long idle in pings |
| `--seed` | none | Fixed seed for repeatable data |

## Message format (key = vehicle_id)

| Field | Meaning |
|---|---|
| `vehicle_id` | Truck ID, e.g. `TRK-014` |
| `ts` | UTC timestamp, ISO 8601 |
| `lat`, `lon` | GPS position |
| `speed_kmh` | Speed in km/h |
| `rpm` | Engine RPM |
| `fuel_flow_lph` | Fuel flow in liters per hour |
| `ignition` | `ON` or `OFF` |

## Dirty records (for NiFi to catch)

Null speed, negative speed, `lat` = 999, missing `fuel_flow_lph`, duplicates.

## Kaggle replay

`replay_kaggle.py` replays a real Kaggle dataset through the same topic. The data file is not in Git. See the team README for the download link.