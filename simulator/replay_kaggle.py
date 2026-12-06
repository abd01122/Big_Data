import argparse
import json
import time
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer

COL = {
    "veh": "VehId",
    "day": "DayNum",
    "trip": "Trip",
    "t_ms": "Timestamp(ms)",
    "lat": "Latitude[deg]",
    "lon": "Longitude[deg]",
    "speed": "Vehicle Speed[km/h]",
    "rpm": "Engine RPM[RPM]",
    "fuel": "Fuel Rate[L/hr]",
    "maf": "MAF[g/sec]",
}
AIR_FUEL_RATIO = 14.7      # gasoline, stoichiometric
GASOLINE_G_PER_L = 745.0   # approximate density

stats = {"ok": 0, "failed": 0}


def on_delivery(err, msg):
    if err:
        stats["failed"] += 1
    else:
        stats["ok"] += 1


def clean(v):
    return None if pd.isna(v) else v


def pick_vehicles(path, n):
    """Pass 1: find the n vehicles with the most rows that have fuel data."""
    counts = pd.Series(dtype="float64")
    cols = [COL["veh"], COL["fuel"], COL["maf"]]
    for chunk in pd.read_csv(path, usecols=cols, chunksize=500_000):
        usable = chunk[COL["fuel"]].notna() | chunk[COL["maf"]].notna()
        counts = counts.add(chunk.loc[usable, COL["veh"]].value_counts(), fill_value=0)
    return list(counts.nlargest(n).index)


def load_vehicles(path, vehicles, keep_nulls):
    """Pass 2: load only the chosen vehicles, estimate fuel, sort in time order."""
    parts = []
    for chunk in pd.read_csv(path, usecols=list(COL.values()), chunksize=500_000):
        parts.append(chunk[chunk[COL["veh"]].isin(vehicles)])
    df = pd.concat(parts, ignore_index=True)

    estimated = df[COL["maf"]] / AIR_FUEL_RATIO * 3600 / GASOLINE_G_PER_L
    df["fuel_lph"] = df[COL["fuel"]].fillna(estimated).round(2)
    if not keep_nulls:
        df = df.dropna(subset=["fuel_lph"])
    return df.sort_values([COL["veh"], COL["day"], COL["trip"], COL["t_ms"]])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", required=True, help="path to vehicle_data.csv")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="raw-fleet-telematics")
    ap.add_argument("--vehicles", type=int, default=20, help="how many vehicles to replay")
    ap.add_argument("--interval", type=float, default=1.0, help="seconds between rounds (one ping per vehicle per round)")
    ap.add_argument("--limit", type=int, default=0, help="stop after N messages (0 = all)")
    ap.add_argument("--keep-nulls", action="store_true",
                    help="also send rows with no fuel data (dirty records for NiFi)")
    args = ap.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap, "message.timeout.ms": 10000})
    try:
        producer.list_topics(timeout=5)
    except Exception as e:
        raise SystemExit(f"Cannot reach Kafka at {args.bootstrap}: {e}\n"
                         "Is the stack running? Check: docker compose ps")

    print("Pass 1/2: choosing vehicles (this can take a minute)...")
    vehicles = pick_vehicles(args.file, args.vehicles)
    print(f"Chosen vehicles: {[int(v) for v in vehicles]}")
    print("Pass 2/2: loading their rows...")
    df = load_vehicles(args.file, vehicles, args.keep_nulls)

    streams = {}
    for vid, sub in df.groupby(COL["veh"]):
        streams[vid] = sub.to_dict("records")
    print(f"{len(df)} rows ready for {len(streams)} vehicles. Sending to {args.topic}. Ctrl+C to stop.")

    pos = {vid: 0 for vid in streams}
    sent = 0
    try:
        while any(pos[v] < len(streams[v]) for v in streams):
            for vid, rows in streams.items():
                if pos[vid] >= len(rows):
                    continue
                row = rows[pos[vid]]
                pos[vid] += 1
                rpm = clean(row[COL["rpm"]])
                speed = clean(row[COL["speed"]])
                fuel = clean(row["fuel_lph"])
                if rpm == 0:
                    fuel = 0.0          # engine not turning: no fuel burned
                powered = (rpm is not None and rpm > 0) or (speed is not None and speed > 0)
                msg = {
                    "vehicle_id": f"VED-{int(vid):04d}",
                    "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "lat": clean(row[COL["lat"]]),
                    "lon": clean(row[COL["lon"]]),
                    "speed_kmh": speed,
                    "rpm": None if rpm is None else int(rpm),
                    "fuel_flow_lph": fuel,
                    "ignition": "ON" if powered else "OFF",
                }
                producer.produce(args.topic, key=msg["vehicle_id"], value=json.dumps(msg),
                                 callback=on_delivery)
                sent += 1
                if args.limit and sent >= args.limit:
                    raise KeyboardInterrupt
            producer.poll(0)
            if sent % 500 < len(streams):
                print(f"enqueued {sent}, delivered {stats['ok']}, failed {stats['failed']}")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        print(f"Stopped. enqueued {sent}, delivered {stats['ok']}, failed {stats['failed']}")


if __name__ == "__main__":
    main()