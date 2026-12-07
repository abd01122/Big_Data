#!/usr/bin/env python3
"""Publish deterministic role-6 test telemetry to a clean Kafka topic.

This is a QA helper for roles 6/7. It lets us test alerts without changing the
simulator or NiFi. By default it writes the merged-NiFi contract:

    vehicle_id, ts, lat, lon, speed_mph, rpm, fuel_flow_gph, ignition

Use --contract kmh to write the completed-flow contract instead:

    speed_kmh, fuel_flow_lph, harsh_brake, ...

Examples (inside the simulator container):
    python feed_clean_topic.py --bootstrap kafka:29092 \
        --topic clean-fleet-telematics-test --scenario all --window-seconds 10
"""
import argparse
import json
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

KMH_PER_MPH = 1.609344
LPH_PER_GPH = 3.785411784


def pings_for(scenario, window_seconds):
    if scenario == "speeding":
        return [("TEST-SPEEDING", 80.0)] * 5
    if scenario == "harsh_braking":
        return [
            ("TEST-BRAKING", 80.0),
            ("TEST-BRAKING", 80.0),
            ("TEST-BRAKING", 50.0),
            ("TEST-BRAKING", 40.0),
            ("TEST-BRAKING", 40.0),
        ]
    if scenario == "idling":
        count = int(window_seconds) + 2
        return [("TEST-IDLE", 0.0)] * count
    if scenario == "normal":
        return [("TEST-NORMAL", 40.0)] * 5
    raise ValueError(f"unknown scenario: {scenario}")


def record(vehicle_id, ts, speed_mph, contract):
    rpm = 800 if speed_mph < 1.0 else int(1000 + speed_mph * 15)
    fuel_gph = 2.0 if speed_mph < 1.0 else 5.0 + 0.15 * speed_mph
    base = {
        "vehicle_id": vehicle_id,
        "ts": ts,
        "lat": 30.0444,
        "lon": 31.2357,
        "rpm": rpm,
        "ignition": "ON",
    }
    if contract == "kmh":
        base.update(
            {
                "speed_kmh": round(speed_mph * KMH_PER_MPH, 1),
                "fuel_flow_lph": round(fuel_gph * LPH_PER_GPH, 2),
                "harsh_brake": False,
            }
        )
    else:
        base.update(
            {
                "speed_mph": round(speed_mph, 1),
                "fuel_flow_gph": round(fuel_gph, 2),
            }
        )
    return base


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="127.0.0.1:9092")
    parser.add_argument("--topic", default="clean-fleet-telematics")
    parser.add_argument(
        "--scenario",
        default="all",
        choices=["all", "normal", "speeding", "harsh_braking", "idling"],
    )
    parser.add_argument("--window-seconds", type=int, default=10)
    parser.add_argument("--ping-interval", type=float, default=1.0)
    parser.add_argument("--contract", choices=["mph", "kmh"], default="mph")
    parser.add_argument(
        "--windows-back",
        type=int,
        default=2,
        help="place the test window this many windows in the past",
    )
    args = parser.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap})
    producer.list_topics(timeout=5)

    now = int(time.time())
    window = max(1, args.window_seconds)
    start = (now // window) * window - window * max(1, args.windows_back)

    scenarios = (
        ["normal", "speeding", "harsh_braking", "idling"]
        if args.scenario == "all"
        else [args.scenario]
    )

    sent = 0
    for scenario in scenarios:
        for index, (vehicle_id, speed_mph) in enumerate(
            pings_for(scenario, args.window_seconds)
        ):
            ts = datetime.fromtimestamp(
                start + index * args.ping_interval, tz=timezone.utc
            ).strftime("%Y-%m-%dT%H:%M:%SZ")
            producer.produce(
                args.topic,
                key=vehicle_id,
                value=json.dumps(record(vehicle_id, ts, speed_mph, args.contract)),
            )
            sent += 1

    producer.flush()
    print(
        f"produced {sent} message(s) to {args.topic} "
        f"contract={args.contract} scenario={args.scenario} "
        f"window={args.window_seconds}s"
    )


if __name__ == "__main__":
    main()
