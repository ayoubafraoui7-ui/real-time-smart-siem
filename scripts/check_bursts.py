"""Offline validation of the simultaneous producer demo and dashboard feed."""
import csv
import json
import sys
from collections import Counter
from pathlib import Path
from uuid import uuid5, NAMESPACE_URL

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.live_report import R, audit, rows, timestamp
from scripts.validate_recovery import latency
from benchmarks.concurrent_demo import SIZES


def oracle(events):
    result = {}
    failed = [e for e in sorted(events, key=lambda e:e["event_id"]) if e["status"]=="FAILED"]
    def add(e, kind, n):
        aid = str(uuid5(NAMESPACE_URL, f"{e['event_id']}:{kind}"))
        result[aid] = [kind,n]
    for host in (1,2,3):
        group = [e for e in failed if e["source_ip"].endswith(f".{host}")]
        add(group[2],"REPEATED_FAILURES",3)
        add(group[4],"BRUTE_FORCE",5)
        if host == 1:
            add(group[19],"CRITICAL_BRUTE_FORCE",20)
        if host == 2:
            add(group[4],"PASSWORD_SPRAYING",5)
    add(next(e for e in events if e["status"]=="SUCCESS" and e["username"].endswith("_recovery")),
        "SUCCESS_AFTER_FAILURES",5)
    add([e for e in failed if e["username"].endswith("_distributed")][4],"DISTRIBUTED_ATTACK",5)
    return result


def check(folder):
    config = folder/"sizes.json"
    sizes = json.loads(config.read_text()) if config.exists() else SIZES
    inputs = list(rows(folder/"input.jsonl"))
    samples = list(rows(folder/"timeline.jsonl"))
    feed = list(rows(folder/"dashboard.jsonl"))
    logs = [r for r in inputs if r["burst"]]
    ids = {r["event"]["event_id"]:r["event"] for r in logs}
    alerts = [x for x in feed if x["topic"]=="security-alerts" and x["value"]["event_id"] in ids]
    unique = {}
    for x in alerts:
        unique.setdefault(x["value"]["alert_id"],x)
    observed = {k:[x["value"]["alert_type"],x["value"]["failure_count"]] for k,x in unique.items()}
    expected = {}
    bursts = []
    for i,n in enumerate(sizes,1):
        events = [r["event"] for r in logs if r["burst"]==i]
        if len(events)!=n:
            raise ValueError(f"Incomplete burst {i}")
        group = oracle(events)
        expected.update(group)
        p = next(s["producers"] for s in samples if s.get("burst")==i)
        t = min(x["start"] for x in p)
        bursts.append(dict(events=n, partitions=len({x["partition"] for x in p}),
            distributed_partitions=len({r["partition"] for r in logs if r["burst"]==i
                                         and r["event"]["username"].endswith("_distributed")}),
            overlap=max(x["start"] for x in p)<min(x["submitted"] for x in p),
            submit_ms=round(1000*(max(x["submitted"] for x in p)-t),2),
            ack_ms=round(1000*(max(x["confirmed"] for x in p)-t),2),
            correct_alerts=sum(observed.get(k)==v for k,v in group.items())))
    times = [(int(timestamp(r["event"]["timestamp"])*1000),r["event"]) for r in inputs]
    ends = {int(timestamp(e["timestamp"])//10)*10000+step*10000 for e in ids.values() for step in range(1,7)}
    # Adjacent campaigns can share a sliding window. Count previous heartbeats.
    neighbours = 0
    for path in R.glob("concurrent_*/input.jsonl"):
        if path.parent == folder:
            continue
        for r in rows(path):
            t = int(timestamp(r["event"]["timestamp"])*1000)
            if min(ends)-60000 <= t < max(ends):
                times.append((t,r["event"]))
                neighbours += 1
    for path in R.glob("events_*.jsonl"):
        for r in rows(path):
            t = int(timestamp(r["event"]["timestamp"])*1000)
            if r["offset"] is not None and min(ends)-60000 <= t < max(ends):
                times.append((t,r["event"]))
                neighbours += 1
    windows = []
    for end in sorted(ends):
        group = [e for t,e in times if end-60000<=t<end]
        failed = Counter(e["source_ip"] for e in group if e["status"]=="FAILED")
        metrics = [x["value"] for x in feed if x["topic"]=="security-metrics" and x["value"]["window_end_ms"]==end]
        truth = [len(group),failed.total(),len(group)-failed.total()]
        actual = [[m["total_events"],m["total_failed"],m["total_success"]] for m in metrics]
        windows.append(dict(end=end,expected=truth,actual=actual,match=bool(actual) and all(a==truth for a in actual)))
    lag = [s for s in samples if "lag" in s]
    delays = [timestamp(x["received_at"])-timestamp(ids[x["value"]["event_id"]]["produced_at"]) for x in unique.values()]
    report = dict(bursts=bursts,neighbours=neighbours,distinct_ids=len(ids),distinct_offsets=len({(r["partition"],r["offset"]) for r in logs}),
        alerts=len(unique),duplicates=len(alerts)-len(unique),parity=expected==observed,
        types=Counter(v[0] for v in observed.values()),consumer_seconds=latency(delays),
        matched=sum(w["match"] for w in windows),windows=windows,
        audit={k:audit(set(ids),k) for k in ("IP","USER")},
        peak_lag=max(sum(s["lag"]) for s in lag),final_lag=lag[-1]["lag"],
        failed_checkpoints=lag[-1]["counts"]["failed"]-lag[0]["counts"]["failed"])
    report["checks"] = {
        "concurrent": all(b["overlap"] and b["partitions"] == 3 for b in bursts),
        "distributed_across_partitions": all(b["distributed_partitions"] == 3 for b in bursts),
        "delivered": report["distinct_offsets"] == report["distinct_ids"] == sum(sizes),
        "branch_audit": all(v["missing"] == v["extra"] == 0 for v in report["audit"].values()),
        "alert_ids_and_counts": report["parity"] and report["duplicates"] == 0,
        "window_counts": report["matched"] == len(ends),
        "drained": not any(report["final_lag"]),
        "checkpoint_health": report["failed_checkpoints"] == 0 and
            lag[-1]["counts"]["completed"] > lag[0]["counts"]["completed"],
    }
    report["passed"] = all(report["checks"].values())
    (folder/"report.json").write_text(json.dumps(report,indent=2))
    with (folder/"bursts.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=bursts[0])
        writer.writeheader()
        writer.writerows(bursts)
    for topic in ("security-alerts","security-metrics"):
        with (folder/f"{topic}.jsonl").open("w") as f:
            for x in feed:
                v=x["value"]
                if x["topic"]==topic and (v.get("event_id") in ids if topic=="security-alerts" else v["window_end_ms"] in ends):
                    print(json.dumps(v),file=f)
    print({k:v for k,v in report.items() if k!="windows"},len(windows))
    return report


if __name__=="__main__":
    sys.exit(0 if check(R/f"concurrent_{sys.argv[1]}")["passed"] else 1)
