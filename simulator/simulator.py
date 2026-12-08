import argparse
import json
import math
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer


class Truck:
    """One truck as a state machine: PARKED -> IDLING -> DRIVING -> BRAKING -> IDLING ..."""

    def __init__(self, vehicle_id):
        self.vehicle_id = vehicle_id
        self.lat = 30.0444 + random.uniform(-0.05, 0.05)   # around Cairo
        self.lon = 31.2357 + random.uniform(-0.05, 0.05)
        self.heading = random.uniform(0, 360)
        self.speed = 0.0
        self.target_speed = 0.0
        self.state = "PARKED"
        self.ticks_left = random.randint(5, 30)
        self.scenario = None

    def set_scenario(self, scenario, idle_ticks):
        """Force one truck to behave in a way that triggers a specific alert."""
        self.scenario = scenario
        if scenario == "speeding":
            self.state, self.ticks_left, self.target_speed = "DRIVING", 10**6, 125
        elif scenario == "long_idle":
            self.state, self.ticks_left, self.speed = "IDLING", idle_ticks, 0.0
        elif scenario == "harsh_braking":
            self.state, self.ticks_left, self.target_speed, self.speed = "DRIVING", 30, 70, 70.0

    def next_state(self):
        if self.scenario == "harsh_braking":
            if self.state == "DRIVING":
                self.state, self.ticks_left = "BRAKING", 3
            else:
                self.state, self.ticks_left, self.target_speed = "DRIVING", 30, 70
            return
        if self.scenario == "long_idle":
            self.scenario = None          # idle finished, go back to normal behaviour

        if self.state == "PARKED":
            self.state, self.ticks_left = "IDLING", random.randint(10, 40)
        elif self.state == "IDLING":
            if random.random() < 0.7:
                self.state = "DRIVING"
                self.ticks_left = random.randint(40, 200)
                # 20% of trips are speeding trips
                self.target_speed = random.uniform(115, 130) if random.random() < 0.2 else random.uniform(40, 80)
            else:
                self.state, self.ticks_left = "PARKED", random.randint(10, 60)
        elif self.state == "DRIVING":
            r = random.random()
            if r < 0.3:
                self.state, self.ticks_left = "BRAKING", 3      # harsh braking
            elif r < 0.6:
                self.state = "IDLING"
                # 20% are long idles (the alert case)
                self.ticks_left = random.randint(300, 400) if random.random() < 0.2 else random.randint(10, 60)
            else:
                self.ticks_left = random.randint(40, 200)
                self.target_speed = random.uniform(40, 80)
        elif self.state == "BRAKING":
            self.state, self.ticks_left = "IDLING", random.randint(10, 40)

    def step(self):
        self.ticks_left -= 1
        if self.ticks_left <= 0:
            self.next_state()

        if self.state in ("PARKED", "IDLING"):
            self.speed = 0.0
        elif self.state == "DRIVING":
            diff = self.target_speed - self.speed
            self.speed = max(0.0, self.speed + max(-5, min(5, diff)) + random.uniform(-1, 1))
        elif self.state == "BRAKING":
            self.speed = max(0.0, self.speed - 20)        # drop of 20 km/h per ping

        # move the truck (1 second per ping)
        dist_km = self.speed / 3600
        self.heading += random.uniform(-5, 5)
        rad = math.radians(self.heading)
        self.lat += dist_km * math.cos(rad) / 111
        self.lon += dist_km * math.sin(rad) / (111 * math.cos(math.radians(self.lat)))

        # engine values
        if self.state == "PARKED":
            ignition, rpm, fuel = "OFF", 0, 0.0
        elif self.state == "IDLING":
            ignition, rpm, fuel = "ON", int(random.gauss(800, 30)), random.uniform(2.0, 3.0)
        else:
            ignition = "ON"
            rpm = int(1000 + self.speed * 15 + random.uniform(-100, 100))
            fuel = 5 + 0.15 * self.speed + random.uniform(-1, 1)

        return {
            "vehicle_id": self.vehicle_id,
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "lat": round(self.lat, 6),
            "lon": round(self.lon, 6),
            "speed_kmh": round(self.speed, 1),
            "rpm": rpm,
            "fuel_flow_lph": round(fuel, 2),
            "ignition": ignition,
        }


def make_dirty(rec):
    """Corrupt a record on purpose so NiFi has something to catch."""
    kind = random.choice(["null_speed", "negative_speed", "bad_gps", "missing_field"])
    bad = dict(rec)
    if kind == "null_speed":
        bad["speed_kmh"] = None
    elif kind == "negative_speed":
        bad["speed_kmh"] = -abs(bad["speed_kmh"]) - 5
    elif kind == "bad_gps":
        bad["lat"] = 999.0
    else:
        bad.pop("fuel_flow_lph", None)
    return bad


stats = {"ok": 0, "failed": 0}


def on_delivery(err, msg):
    if err:
        stats["failed"] += 1
    else:
        stats["ok"] += 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="raw-fleet-telematics")
    ap.add_argument("--trucks", type=int, default=20)
    ap.add_argument("--interval", type=float, default=1.0, help="seconds between rounds of pings")
    ap.add_argument("--dirty-rate", type=float, default=0.03)
    ap.add_argument("--scenario", default="normal",
                    choices=["normal", "speeding", "long_idle", "harsh_braking"])
    ap.add_argument("--idle-ticks", type=int, default=330,
                    help="length of the long idle in pings (330 is about 5.5 min at 1 per second)")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    producer = Producer({"bootstrap.servers": args.bootstrap, "message.timeout.ms": 10000})
    try:
        producer.list_topics(timeout=5)
    except Exception as e:
        raise SystemExit(f"Cannot reach Kafka at {args.bootstrap}: {e}\n"
                         "Is the stack running? Check: docker compose ps")

    trucks = [Truck(f"TRK-{i:03d}") for i in range(1, args.trucks + 1)]
    if args.scenario != "normal":
        trucks[0].set_scenario(args.scenario, args.idle_ticks)
        print(f"Scenario '{args.scenario}' forced on {trucks[0].vehicle_id}")
    print(f"Sending {args.trucks} trucks to {args.topic} at {args.bootstrap}. Ctrl+C to stop.")

    sent = 0
    try:
        while True:
            for truck in trucks:
                rec = truck.step()
                messages = [rec]
                if random.random() < args.dirty_rate:
                    messages = [make_dirty(rec)]
                elif random.random() < args.dirty_rate / 2:
                    messages = [rec, rec]                  # duplicate
                for m in messages:
                    producer.produce(args.topic, key=truck.vehicle_id, value=json.dumps(m),
                                     callback=on_delivery)
                    sent += 1
            producer.poll(0)
            if sent % 200 < args.trucks * 2:
                print(f"sent {sent} messages")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        print(f"Stopped. Total sent: {sent}")


if __name__ == "__main__":
    main()