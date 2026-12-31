"""Synthetic bursts on three Kafka partitions. Run on the dedicated SIEM cluster."""
import argparse
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from threading import Barrier
from uuid import uuid4

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from benchmarks.observe import get

BROKER = "localhost:9092"
SIZES = (150, 600, 1500)


def utc():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def batch(run, burst, n, stamp):
    """Same event time. UUID order puts the success after the five failures."""
    prefix = f"demo_{run}_{burst}"
    net = f"10.233.{burst}."
    data = []
    def add(host, user, failed=True, service="SSH"):
        data.append(dict(timestamp=stamp, source_ip=net + str(host),
                         username=f"{prefix}_{user}", status="FAILED" if failed else "SUCCESS",
                         service=service))
    for _ in range(20):
        add(1, "critical")
    for i in range(5):
        add(2, f"spray_{i}", service="WEB")
    # Consecutive positions rotate through the three Kafka producers.
    for i in range(5):
        add(10+i, "distributed", service="VPN")
    for _ in range(5):
        add(3, "recovery", service="FTP")
    add(3, "recovery", False, "FTP")
    for i in range(n-len(data)):
        add(20+i%200, f"normal_{i}", False, "WEB")
    for e, eid in zip(data, sorted(str(uuid4()) for _ in data)):
        e["event_id"] = eid
    return data


def send_part(producer, part, events, gate, burst):
    gate.wait(timeout=10)
    start = time.time()
    pending = []
    for e in events:
        e["produced_at"] = utc()
        future = producer.send("auth-logs", key=e["source_ip"].encode(),
                               value=json.dumps(e).encode(), partition=part)
        pending.append((e, future))
        if len(pending) == 1 and burst:
            gate.wait(timeout=10)
    sent = time.time()
    records = []
    for event, future in pending:
        meta = future.get(timeout=30)
        records.append(dict(kind="load" if burst else "heartbeat", burst=burst,
                            partition=meta.partition, offset=meta.offset, event=event))
    return dict(partition=part, start=start, submitted=sent, confirmed=time.time(),
                count=len(records)), records


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--large", action="store_true")
    sizes = (150, 1500, 3000) if parser.parse_args().large else SIZES
    run = uuid4().hex[:8]
    folder = ROOT / "results" / f"concurrent_{run}"
    job, = [j["jid"] for j in get("overview")["jobs"] if j["state"] == "RUNNING"]
    monitor = KafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False)
    topics = ["security-alerts", "security-metrics", "invalid-logs"]
    parts = [TopicPartition(t, p) for t in topics for p in monitor.partitions_for_topic(t)]
    monitor.assign(parts)
    for p, end in monitor.end_offsets(parts).items():
        monitor.seek(p, end)
    lag_reader = KafkaConsumer(bootstrap_servers=BROKER, group_id="siem-flink-processing",
                               enable_auto_commit=False)
    inputs = [TopicPartition("auth-logs", p) for p in range(3)]
    def lag():
        ends = lag_reader.end_offsets(inputs)
        return [ends[p] - lag_reader.committed(p) for p in inputs]
    if any(lag()):
        raise RuntimeError("Wait for zero lag before starting")
    producers = [KafkaProducer(bootstrap_servers=BROKER, client_id=f"demo-{run}-{i}",
                               acks="all", linger_ms=5) for i in range(3)]
    for producer in producers:
        assert producer.partitions_for("auth-logs") == {0, 1, 2}
    folder.mkdir()
    (folder/"sizes.json").write_text(json.dumps(sizes))
    print(folder, flush=True)
    with ThreadPoolExecutor(3) as pool, (folder/"input.jsonl").open("x") as logs, \
            (folder/"dashboard.jsonl").open("x") as out, (folder/"timeline.jsonl").open("x") as timeline:
        start = time.monotonic()
        burst = 0
        next_tick = next_sample = 0
        last_burst = None
        while True:
            elapsed = time.monotonic() - start
            if elapsed >= next_tick and (last_burst is None or elapsed-last_burst < 78):
                stamp = utc()
                if burst < len(sizes) and elapsed >= burst*12:
                    burst += 1
                    events = batch(run, burst, sizes[burst-1], stamp)
                    number = burst
                    if burst == len(sizes):
                        last_burst = elapsed
                else:
                    events = [dict(event_id=str(uuid4()), timestamp=stamp, source_ip=f"192.0.2.{i+1}",
                                   username=f"heartbeat_{run}", status="SUCCESS", service="WEB") for i in range(3)]
                    number = 0
                gate = Barrier(3)
                tasks = [pool.submit(send_part, producers[i], i, events[i::3], gate, number) for i in range(3)]
                timings = []
                for task in tasks:
                    timing, records = task.result()
                    timings.append(timing)
                    for record in records:
                        print(json.dumps(record), file=logs)
                logs.flush()
                if number:
                    print(json.dumps(dict(burst=number, producers=timings)), file=timeline, flush=True)
                    print("Burst", number, "acknowledged", len(events), flush=True)
                next_tick = elapsed + 1
            for p, messages in monitor.poll(timeout_ms=200).items():
                for msg in messages:
                    record = dict(received_at=utc(), topic=p.topic, partition=p.partition,
                                  offset=msg.offset, value=json.loads(msg.value))
                    print(json.dumps(record), file=out, flush=True)
            if elapsed >= next_sample:
                backlog = lag()
                cp = get(job + "/checkpoints")
                print(json.dumps(dict(at=utc(), job=job, lag=backlog, counts=cp["counts"])),
                      file=timeline, flush=True)
                next_sample = elapsed + 3
                if last_burst is not None and elapsed-last_burst >= 85 and not any(backlog):
                    break
                if elapsed > 240:
                    raise TimeoutError("Drain timeout")
    for client in producers + [lag_reader, monitor]:
        client.close()


if __name__ == "__main__":
    main()
