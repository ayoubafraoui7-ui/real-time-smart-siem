"""Check the fast branch independently of the existing windowed endurance results."""
import csv
import sys
from collections import Counter, deque
from pathlib import Path
from statistics import linear_regression

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.endurance import evaluate
from scripts.live_report import R, read, rows, timestamp, latency


def expected_early(events):
    """Independent oracle for the benchmark's single ordered attack IP."""
    recent = deque()
    last = {}
    expected = Counter()
    for ts, eid in events:
        if recent and ts < recent[-1]:
            raise ValueError("Out-of-order benchmark timestamps")
        end = (ts // 10000 + 1)*10000
        while recent and recent[0] < end-60000:
            recent.popleft()
        recent.append(ts)
        for n, kind in [(3,"REPEATED_FAILURES"), (5,"BRUTE_FORCE"), (20,"CRITICAL_BRUTE_FORCE")]:
            if len(recent) >= n and end-last.get(kind,-60000) >= 60000:
                expected[eid,kind,end,len(recent)] += 1
                last[kind] = end
    return expected


def input_rate(samples, start, end, name):
    data = [(s["time"]-start, s["vertices"][name][1]) for s in samples
            if start <= s["time"] <= end and name in s["vertices"]
            and s["vertices"][name][0]=="RUNNING"]
    if len(data)<10 or data[-1][0]-data[0][0]<60:
        return None
    return round(linear_regression(*zip(*data)).slope,3)


def measure(label):
    early = read(R/f"{label}_early.json")
    run = early["run"]
    manifest, = [read(p) for p in R.glob(f"live_benchmark_*_{run}.json")]
    attack, failures = [], []
    for line in rows(R/f"events_{run}.jsonl"):
        e = line["event"]
        if line["kind"]=="load" and e["status"]=="FAILED" and line["offset"] is not None:
            t = timestamp(e["timestamp"])
            failures.append(t)
            if e["source_ip"]==manifest["attack_ip"]:
                attack.append((line["partition"],line["offset"],int(t*1000),e["event_id"]))
    if len({a[0] for a in attack}) != 1:
        raise ValueError("Expected a single Kafka partition for the test IP")
    expected = expected_early((ts,eid) for _,_,ts,eid in sorted(attack))
    actual = Counter((a["event_id"],a["alert_type"],a["window_end_ms"],a["failure_count"])
                     for a in early["records"])
    samples = list(rows(R/f"{label}.jsonl"))
    telemetry = [s for s in samples if "lag" in s]
    fast, = [k for k in telemetry[0]["vertices"] if k.startswith("Provisional IP Thresholds")]
    filt, = [k for k in telemetry[0]["vertices"] if k.startswith("Failed Logins")]
    for row, stage in zip(evaluate(label),manifest["stages"],strict=True):
        if row["run"]!=run:
            raise ValueError("Different runs")
        start,end = stage["start"],stage["end"]
        delays = latency([timestamp(a["detected_at"])-timestamp(a["produced_at"])
                          for a in early["records"] if start <= timestamp(a["produced_at"]) < end])
        checks = []
        for begin in (start+30,(start+end)/2):
            if begin>=end:
                checks.append((None,None,None,False))
                continue
            failed = sum(begin <= t < end for t in failures)/(end-begin)
            f = input_rate(telemetry,begin,end,filt)
            ip = input_rate(telemetry,begin,end,fast)
            checks.append((f,ip,round(failed,3),bool(f and ip and
                           f>=row["target"]*.95 and ip>=failed*.95)))
        yield dict(row,confirm_lag=manifest.get("confirm_lag",False),
                   filter_eps=checks[0][0],failed_branch_eps=checks[0][1],
                   failed_sent_eps=checks[0][2],tail_filter_eps=checks[1][0],
                   tail_failed_branch_eps=checks[1][1],tail_failed_sent_eps=checks[1][2],
                   prealerts=delays["n"],early_mean_s=delays.get("mean"),early_p95_s=delays.get("p95"),
                   run_missing_early=sum((expected-actual).values()),
                   run_extra_early=sum((actual-expected).values()),
                   dual_passed=bool(row["endurance_passed"] and expected==actual and delays["n"]
                                    and all(c[-1] for c in checks) and len(samples)==len(telemetry)))


if __name__=="__main__":
    data = [r for label in sys.argv[1:] for r in measure(label)]
    with (R/"dual_capacity.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=data[0])
        writer.writeheader()
        writer.writerows(data)
    print("Validated:",[(r["label"],r["target"]) for r in data if r["dual_passed"]])
