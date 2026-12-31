"""Read-only reconciliation of producer manifests, branch audits and Kafka outputs."""
import csv
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from time import monotonic

from kafka import KafkaConsumer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.validate_recovery import expected, latency, read, R
from flink.preprocessing import validate_log


def rows(path):
    with path.open(encoding="utf8") as f:
        decoder = json.JSONDecoder()
        for line in f:
            line = line.strip()
            # Workers sharing a PID can append two JSON arrays before a newline.
            while line:
                value, stop = decoder.raw_decode(line)
                yield value
                line = line[stop:].lstrip()


def verify_input(run):
    """Read the exact offset ranges, without joining the Flink group."""
    manifest = {(r["partition"], r["offset"]): r["event"]
                for r in rows(R / f"events_{run}.jsonl") if r["offset"] is not None}
    c = KafkaConsumer(bootstrap_servers="localhost:9092", group_id=None,
                      enable_auto_commit=False, auto_offset_reset="none")
    parts = [TopicPartition("auth-logs", i) for i in range(3)]
    c.assign(parts)
    ends = {}
    for p in parts:
        offsets = [o for i, o in manifest if i == p.partition]
        c.seek(p, min(offsets))
        ends[p] = max(offsets)+1
    until = monotonic()+60
    mismatches = 0
    while any(c.position(p)<ends[p] for p in parts):
        if monotonic() > until:
            raise TimeoutError("Kafka input range unavailable")
        for p, batch in c.poll(timeout_ms=1000).items():
            for record in batch:
                key = (p.partition, record.offset)
                if key in manifest:
                    mismatches += manifest.pop(key) != json.loads(record.value)
    c.close()
    return dict(missing_offsets=len(manifest), payload_mismatches=mismatches)


def outputs(topics=("security-alerts", "security-metrics")):
    c = KafkaConsumer(bootstrap_servers="localhost:9092", group_id=None, enable_auto_commit=False)
    parts = [TopicPartition(t, i) for t in topics
             for i in c.partitions_for_topic(t)]
    c.assign(parts)
    ends = c.end_offsets(parts)
    c.seek_to_beginning(*parts)
    until = monotonic() + 60
    while any(c.position(p) < ends[p] for p in parts):
        if monotonic() > until:
            raise TimeoutError("Incomplete Kafka snapshot")
        for p, batch in c.poll(timeout_ms=1000).items():
            for r in batch:
                if r.offset < ends[p]:
                    yield json.loads(r.value)
    c.close()


def timestamp(s):
    return datetime.fromisoformat(s).timestamp()


def audit(ids, branch, events=None, watermark=None):
    seen = Counter()
    for path in (R / "audit").glob(branch + "-*.jsonl"):
        for end, batch in rows(path):
            seen.update(i for i in batch if i in ids)
    missing = ids - seen.keys()
    pending = {i for i in missing if events and events[i]["event_time_ms"] // 10000 * 10000 + 10000 > watermark}
    return dict(unique=len(seen), missing=len(missing), extra=seen.total() - len(seen),
                beyond_observed_windows=len(pending), unverified_closed=len(missing-pending))


def load_caught_up(sample, targets):
    # Committed offsets are exclusive. A heartbeat on another partition cannot
    # compensate for an uncommitted load event.
    return all(sample["end"][p] - sample["lag"][p] >= end for p, end in targets.items())


def analyze(label, run, records):
    b, = [read(p) for p in R.glob(f"live_benchmark_*_{run}.json")]
    samples = [s for s in rows(R / f"{label}.jsonl") if "lag" in s]
    begin = timestamp(b["started_at"])
    finish = timestamp(b["finished_at"])
    events = {}
    counts = defaultdict(Counter)
    ack = set()
    load_limits = {}
    load_ids = set()
    for r in rows(R / f"events_{run}.jsonl"):
        if r["offset"] is None:
            continue
        ack.add((r["partition"], r["offset"]))
        e, err = validate_log(json.dumps(r["event"]))
        if err:
            raise ValueError(err)
        events[e["event_id"]] = e
        if r["kind"] == "load":
            load_ids.add(e["event_id"])
            part = r["partition"]
            load_limits[part] = max(load_limits.get(part, 0), r["offset"] + 1)
        t = e["event_time_ms"]
        for end in range(t // 10000 * 10000 + 10000, t + 60001, 10000):
            counts[end][e["status"]] += 1
    # Neighbouring runs may contribute heartbeats to the same sliding windows.
    neighbours = 0
    for path in [*R.glob("events_*.jsonl"), *R.glob("concurrent_*/input.jsonl")]:
        if path.stem == "events_" + run:
            continue
        for row in rows(path):
            if row["offset"] is None:
                continue
            e = row["event"]
            t = int(timestamp(e["timestamp"])*1000)
            if begin*1000-60000 <= t <= finish*1000+60000:
                neighbours += 1
                for end in range(t // 10000 * 10000 + 10000, t + 60001, 10000):
                    counts[end][e["status"]] += 1
    ids = set(events)
    attacks = set(b["attack_event_ids"])
    oracle = expected([events[i] for i in attacks & ids])
    # A later run must not close the audit horizon of an earlier one.
    watermark = max((r["window_end_ms"] for r in records if "total_events" in r
                     and "generated_at" in r and timestamp(r["generated_at"]) <= samples[-1]["time"]), default=0)
    first = {}
    metrics = defaultdict(list)
    alerts = []
    for r in records:
        if r.get("event_id") in attacks:
            alerts.append(r)
        elif "total_events" in r and begin*1000 < r["window_end_ms"] <= finish*1000+60000:
            metrics[r["window_end_ms"]].append([r["total_events"], r["total_failed"], r["total_success"]])
    for a in sorted(alerts, key=lambda x: x["detected_at"]):
        first.setdefault(a["alert_id"], a)
    observed = {k: [a["alert_type"], a["window_end_ms"], a["failure_count"], a["event_id"]]
                for k, a in first.items()}
    delays = [timestamp(a["detected_at"]) - timestamp(events[a["event_id"]]["produced_at"])
              for a in first.values()]
    windows = {}
    for end, c in counts.items():
        if begin*1000 < end <= finish*1000 + 60000:
            truth = [c.total(), c["FAILED"], c["SUCCESS"]]
            windows[end] = dict(expected=truth, observed=metrics[end], copies=len(metrics[end]),
                                match=bool(metrics[end]) and all(v == truth for v in metrics[end]))
    # Restrict the observer tail to offsets of this run (another producer may follow).
    limits = [max(o for part, o in ack if part == i)+1 for i in range(3)]
    samples = [s for s in samples if all(x <= y for x,y in zip(s["end"], limits))]
    start, last = samples[0], samples[-1]
    if abs(start["time"] - begin) > 30:
        raise ValueError("Manifest and sample times disagree")
    load = [s for s in samples if s["time"] <= finish]
    def reads(s):
        return min(v[1] for k, v in s["vertices"].items() if "Detection" in k or "Aggregation" in k)
    caught = next((s["time"] - finish for s in samples if s["time"] >= finish
                   and load_limits and load_caught_up(s, load_limits)), None)
    checkpoints = {s["checkpoint"]["id"]: s["checkpoint"] for s in samples
                   if s["checkpoint"] and s["checkpoint"]["trigger_timestamp"] >= begin*1000}
    stats = [items for t, items in rows(R / f"{label}.stats") if items and t <= last["time"]]
    restarts = last["counts"]["restored"] - start["counts"]["restored"]
    report = dict(run=run, input_check=verify_input(run), neighbour_records=neighbours, label=label, producer=b["actual_producer_throughput"],
                  unique_offsets=len(ack), unique_ids=len(ids), errors=b["send_errors"]+b["delivery_errors"]+b["heartbeat_errors"],
                  peak_lag=max(sum(s["lag"]) for s in samples), final_lag=sum(last["lag"]),
                  catchup_s=caught, restarts=restarts,
                  min_branch_input_eps=None if restarts or not load else
                  (reads(load[-1])-reads(start))/(load[-1]["time"]-begin),
                  load_sample_seconds=load[-1]["time"]-begin if load else None,
                  source_backpressure_ms=None if restarts else sum(v[2]-start["vertices"][k][2]
                      for k,v in last["vertices"].items() if k.startswith("Source")),
                  completed=last["counts"]["completed"]-start["counts"]["completed"],
                  failed=last["counts"]["failed"]-start["counts"]["failed"],
                  max_state_bytes=max((s["state_size"] for s in checkpoints.values()), default=None),
                  checkpoint_ms=latency([s["end_to_end_duration"] for s in checkpoints.values()]),
                  peak_cpu_pct=max((sum(float(x["CPUPerc"].strip("%")) for x in batch) for batch in stats), default=None),
                  peak_mem_pct=max((sum(float(x["MemPerc"].strip("%")) for x in batch) for batch in stats), default=None),
                  alert_parity=oracle == observed, expected=len(oracle), distinct=len(first),
                  extra_alerts=len(alerts)-len(first), latency_s=latency(delays),
                  after_close_s=latency([timestamp(a["detected_at"])-a["window_end_ms"]/1000 for a in first.values()]),
                  matched_windows=sum(w["match"] for w in windows.values()), window_count=len(windows),
                  repeated_windows=sum(w["copies"]>1 for w in windows.values()),
                  load_audit=None if label.startswith("baseline") else
                  {k: audit(load_ids, k, events, watermark) for k in ("IP", "USER")},
                  audit=None if label.startswith("baseline") else {k:audit(ids,k,events,watermark) for k in ("IP","USER")})
    (R / f"{label}_report.json").write_text(json.dumps(dict(report, windows=windows, oracle=oracle,
                                                observed=observed, alerts=alerts), indent=2))
    print(report)
    return report


if __name__ == "__main__":
    records = list(outputs())
    reports = [analyze(*pair.split("="), records) for pair in sys.argv[1:]]
    with (R / "live_comparison.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=reports[0])
        writer.writeheader()
        writer.writerows(reports)
