import json
import os
import time
import random
import argparse
import threading

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from kafka import KafkaProducer
from lag_guard import lag_safe


BASE_DIR = Path(__file__).resolve().parent.parent

RESULTS = BASE_DIR / "results"
RESULTS.mkdir(exist_ok=True)


parser = argparse.ArgumentParser()

parser.add_argument(
    "--rate",
    type=int,
    default=100
)

parser.add_argument(
    "--duration",
    type=int,
    default=30
)

parser.add_argument("--next-rates", type=int, nargs="+", default=[])
parser.add_argument("--samples", type=Path)
parser.add_argument("--confirm-lag", action="store_true")
args = parser.parse_args()

RATE = args.rate
DURATION = args.duration

if RATE <= 0 or DURATION <= 0:
    parser.error("Rate and duration must be positive")

rates = [RATE, *args.next_rates]
if any(rate < 1 for rate in rates) or (args.next_rates and not args.samples):
    parser.error("Missing observer or invalid rate")
TOTAL_EVENTS = sum(rates) * DURATION

RUN_ID = uuid4().hex[:8]

random.seed(42)


linger = int(os.getenv("SIEM_LINGER_MS", "10"))
codec = os.getenv("SIEM_COMPRESSION", "gzip")
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",

    value_serializer=lambda v: json.dumps(v).encode("utf-8"),

    key_serializer=lambda k: k.encode("utf-8"),

    acks="all",

    linger_ms=linger,

    batch_size=32768,

    compression_type=None if codec == "none" else codec
)


attack_ip = "10.250.255.250"

attack_username = f"benchmark_attack_{RUN_ID}"

attack_event_ids = []

delivery = {
    "acknowledged": 0,
    "failed": 0
}

lock = threading.Lock()


manifest = (RESULTS / f"events_{RUN_ID}.jsonl").open("x", encoding="utf8")


def record(event, kind, metadata=None, error=None):
    with lock:
        manifest.write(json.dumps(dict(event=event, kind=kind,
            partition=getattr(metadata, "partition", None),
            offset=getattr(metadata, "offset", None), error=error)) + "\n")


def on_success(event, metadata):
    record(event, "load", metadata)

    with lock:
        delivery["acknowledged"] += 1


def on_error(event, exception):
    record(event, "load", error=str(exception))

    with lock:
        delivery["failed"] += 1

    print("Delivery error:", exception)


def generate_event(index):

    now = datetime.now(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")

    # Controlled suspicious traffic
    if index % 10 == 0:

        ip = attack_ip
        username = attack_username
        status = "FAILED"

    else:

        ip = (
            f"10.240."
            f"{random.randint(0, 255)}."
            f"{random.randint(1, 254)}"
        )

        username = (
            f"benchmark_user_"
            f"{random.randint(1, 10000)}"
        )

        status = (
            "SUCCESS"
            if random.random() < 0.95
            else "FAILED"
        )

    event = {
        "event_id": str(uuid4()),
        "timestamp": now,
        "produced_at": now,
        "source_ip": ip,
        "username": username,
        "status": status,
        "service": random.choice(
            ["SSH", "WEB", "FTP", "VPN"]
        )
    }

    if ip == attack_ip:
        attack_event_ids.append(
            event["event_id"]
        )

    return event


print("\n=== LIVE PIPELINE BENCHMARK ===")

print("Run ID:", RUN_ID)
print("Target rate:", RATE, "events/s")
print("Duration:", DURATION, "seconds")
print("Target events:", TOTAL_EVENTS)


started_at = datetime.now(
    timezone.utc
).isoformat()

start = time.perf_counter()

sent = 0

send_errors = 0


def healthy(rate):
    samples = [json.loads(line) for line in args.samples.read_text().splitlines() if line.endswith("}")]
    if not samples or time.time() - samples[-1]["time"] > 15 or "lag" not in samples[-1]:
        return False
    last = samples[-1]
    if any(last["counts"][k] != samples[0]["counts"][k] for k in ("failed", "restored")):
        return False
    if last["checkpoint"] and last["checkpoint"]["end_to_end_duration"] > 18000:
        return False
    return lag_safe(samples, rate, args.confirm_lag)


stages = []
previous = 0
stopped = False
for rate in rates:
    stage_start = time.perf_counter()
    stage = dict(rate=rate, start=time.time(), first=previous)
    for j in range(rate * DURATION):
        i = previous + j

        target_time = stage_start + j / rate

        remaining = target_time - time.perf_counter()

        if remaining > 0:
            time.sleep(remaining)

        event = generate_event(i)

        try:

            future = producer.send(
                "auth-logs",
                key=event["source_ip"],
                value=event
            )

            future.add_callback(on_success, event)
            future.add_errback(on_error, event)

            sent += 1

        except Exception as exc:

            record(event, "load", error=str(exc))
            send_errors += 1
            print("Send error:", exc)

        if (j + 1) % rate == 0:
            if args.samples and not healthy(rate):
                stopped = True
                break

            elapsed = time.perf_counter() - start

            print(
                f"Submitted: {sent}/{TOTAL_EVENTS} | "
                f"Rate: {sent / elapsed:.2f} evt/s"
            )


    previous = i + 1
    stage.update(end=time.time(), attempted=previous-stage["first"], stopped=stopped)
    stages.append(stage)
    if stopped:
        print("Early stop: cluster health limit")
        break

producer.flush()

elapsed = time.perf_counter() - start

finished_at = datetime.now(
    timezone.utc
).isoformat()


with lock:

    acknowledged = delivery["acknowledged"]

    failed = delivery["failed"]


actual_rate = acknowledged / elapsed


# Advance event-time watermarks

print("\n=== CLOSING EVENT TIME WINDOWS ===")

heartbeat_errors = 0
for i in range(75):

    now = datetime.now(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")

    event = {
        "event_id": str(uuid4()),
        "timestamp": now,
        "produced_at": now,
        "source_ip": f"192.168.230.{i % 10 + 1}",
        "username": f"heartbeat_{RUN_ID}",
        "status": "SUCCESS",
        "service": "WEB"
    }

    try:
        meta = producer.send("auth-logs", key=event["source_ip"], value=event,
                             partition=i % 3).get(timeout=10)
        record(event, "heartbeat", meta)
    except Exception as exc:
        record(event, "heartbeat", error=str(exc))
        heartbeat_errors += 1

    if (i + 1) % 15 == 0:
        print(f"Heartbeat: {i + 1}/75")

    time.sleep(1)


producer.flush()
producer.close()
manifest.close()


report = {
    "run_id": RUN_ID,
    "linger_ms": linger,
    "compression": codec,
    "manifest": Path(manifest.name).name,
    "heartbeat_errors": heartbeat_errors,
    "heartbeat_acknowledged": 75 - heartbeat_errors,

    "target_rate": RATE,
    "stages": stages,
    "early_stop": stopped,
    "confirm_lag": args.confirm_lag,

    "target_duration_seconds": DURATION * len(rates),

    "target_events": TOTAL_EVENTS,

    "submitted_events": sent,

    "acknowledged_events": acknowledged,

    "send_errors": send_errors,

    "delivery_errors": failed,

    "actual_duration_seconds": round(
        elapsed, 3
    ),

    "actual_producer_throughput": round(
        actual_rate, 2
    ),

    "attempted_events": previous,
    "plan_completion_percent": round(previous / TOTAL_EVENTS * 100, 2),
    "delivery_success_percent": round(acknowledged / previous * 100, 2),

    "started_at": started_at,

    "finished_at": finished_at,

    "attack_ip": attack_ip,

    "attack_event_ids": attack_event_ids
}


output_file = (
    RESULTS / f"live_benchmark_{RATE}_{RUN_ID}.json"
)


with open(output_file, "w", encoding="utf-8") as f:

    json.dump(report, f, indent=4)


print("\n=== BENCHMARK RESULTS ===\n")

for name, value in report.items():

    if name != "attack_event_ids":
        print(f"{name}: {value}")


print("\nReport saved:", output_file)

print("\nBENCHMARK COMPLETED")
