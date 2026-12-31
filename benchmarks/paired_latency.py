"""Compare early vs final detection using identical event IDs on a dedicated test cluster."""
import json
import sys
import time
from pathlib import Path
from uuid import uuid4

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from benchmarks.concurrent_demo import utc, get, BROKER
from scripts.live_report import outputs, latency, timestamp, R
from flink.detectors.early import RULES


def main():
    job, = [j["jid"] for j in get("overview")["jobs"] if j["state"]=="RUNNING"]
    if not any("Provisional IP Thresholds" in v["name"] for v in get(job)["vertices"]):
        raise SystemExit("Enable SIEM_EARLY first")
    before = get(job+"/checkpoints")["counts"]
    reader = KafkaConsumer(bootstrap_servers=BROKER, group_id="siem-flink-processing",
                           enable_auto_commit=False)
    parts = [TopicPartition("auth-logs", i) for i in range(3)]
    def lag():
        ends = reader.end_offsets(parts)
        return [ends[p]-reader.committed(p) for p in parts]
    if any(lag()):
        raise SystemExit("Initial lag must be zero")
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all", linger_ms=40)
    producer.partitions_for("auth-logs")
    run = uuid4().hex[:8]
    print("Test",run,flush=True)
    expected = {}
    sent = []
    # One new IP every 5 s, 20 failures per IP. Other traffic is successful.
    start = time.monotonic()
    previous = None
    for i in range(3000):
        time.sleep(max(0, start+i/50-time.monotonic()))
        ip, pos = divmod(i,250)
        fail = pos < 20
        stamp = utc()
        # Avoid tying the final event-time/UUID ordering with arrival order
        # when the sending process catches up after a scheduling pause.
        while stamp == previous:
            time.sleep(.001)
            stamp = utc()
        previous = stamp
        event = dict(event_id=str(uuid4()), timestamp=stamp, produced_at=stamp,
                     source_ip=f"10.{int(run[:2],16)}.{int(run[2:4],16)}.{ip+1}" if fail
                               else f"192.0.2.{1+i%200}",
                     username=f"pair_{run}_{ip}" if fail else f"normal_{run}",
                     status="FAILED" if fail else "SUCCESS", service="SSH")
        for n, rule, _ in RULES:
            if pos+1 == n:
                expected[event["event_id"],rule] = stamp
        sent.append(producer.send("auth-logs",key=event["source_ip"].encode(),
                                  value=json.dumps(event).encode()))
        if i % 250 == 249 and sum(lag()) > 1100:
            raise SystemExit("Lag protection")
    for future in sent:
        future.get(timeout=15)
    duration = time.monotonic()-start
    for i in range(75):
        stamp = utc()
        event.update(event_id=str(uuid4()), timestamp=stamp, produced_at=stamp,
                     source_ip=f"192.0.2.{i+1}", username=f"heartbeat_{run}", status="SUCCESS")
        producer.send("auth-logs",key=event["source_ip"].encode(),partition=i%3,
                      value=json.dumps(event).encode()).get(timeout=10)
        time.sleep(1)
    producer.close()
    until = time.monotonic()+90
    while any(lag()) and time.monotonic()<until:
        time.sleep(2)
    final_lag = lag()
    reader.close()
    records = {}
    for row in outputs(["security-prealerts","security-alerts"]):
        key = row["event_id"], row["alert_type"]
        if key in expected:
            kind = "early" if "prealert_id" in row else "final"
            records.setdefault(key,{}).setdefault(kind,row)
    pairs = [dict(event_id=k[0],rule=k[1],produced_at=expected[k],
                  **{kind+"_s":timestamp(row["detected_at"])-timestamp(expected[k])
                     for kind,row in data.items()}) for k,data in records.items() if len(data)==2]
    after = get(job+"/checkpoints")["counts"]
    summary = dict(run=run, job=job, sent=len(sent), actual_eps=len(sent)/duration, lag=final_lag,
                   expected=len(expected), matched=len(pairs),
                   failed=after["failed"]-before["failed"], restored=after["restored"]-before["restored"],
                   faster=sum(p["early_s"]<p["final_s"] for p in pairs),
                   early=latency([p["early_s"] for p in pairs]),
                   final=latency([p["final_s"] for p in pairs]))
    missing = [dict(event_id=k[0],rule=k[1],produced_at=expected[k],
                    received=list(records.get(k,{}))) for k in expected if len(records.get(k,{}))!=2]
    (R/f"paired_{run}.json").write_text(json.dumps(dict(summary,pairs=pairs,missing=missing),indent=2))
    print(summary)
    if len(pairs)!=len(expected) or any(final_lag) or summary["failed"] or summary["restored"]:
        raise SystemExit("Incomplete or unstable measurement")


if __name__=="__main__":
    main()
