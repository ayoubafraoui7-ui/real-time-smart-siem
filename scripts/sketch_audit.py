"""Audit actual Flink sketch outputs against exact counts in a labelled campaign."""
from collections import Counter, defaultdict
import csv
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from scripts.live_report import R, rows, timestamp, read, outputs


def evaluate(label, feed):
    report = read(R/f"{label}_report.json")
    ends = {int(e) for e in report["windows"]}
    unique = defaultdict(set)
    frequencies = defaultdict(Counter)
    totals = Counter()
    # Manifest order does not matter for the reference counts.
    for path in [*R.glob("events_*.jsonl"), *R.glob("concurrent_*/input.jsonl")]:
        for r in rows(path):
            if r["offset"] is None:
                continue
            e = r["event"]
            t = round(timestamp(e["timestamp"])*1000)
            for end in range(t//10000*10000+10000,t+60001,10000):
                if end in ends:
                    totals[end] += 1
                    unique[end].add(e["source_ip"])
                    if e["status"] == "FAILED":
                        frequencies[end][e["source_ip"]] += 1
    summary = []
    for m in feed:
        if "approximate_top_k" not in m or m.get("window_end_ms") not in ends:
            continue
        end = m["window_end_ms"]
        counts = frequencies[end]
        exact = len(unique[end])
        estimated = m["unique_ips_estimated"]
        top = m["approximate_top_k"]
        errors = [v["cms_estimated_count"]-counts[v["source_ip"]] for v in top]
        violations = sum(not v["lower_bound"] <= counts[v["source_ip"]] <= v["estimated_count"] for v in top)
        summary.append(dict(end_ms=end, events=totals[end], failed=counts.total(),
            exact_counts=(totals[end]==m["total_events"] and counts.total()==m["total_failed"]),
            exact_ips=exact, estimated_ips=estimated, hll_error_pct=round(100*abs(exact-estimated)/exact,4),
            published=len(top), cms_underestimates=sum(d<0 for d in errors),
            cms_max_error=max(errors,default=0), space_saving_violations=violations,
            dominant_present=not counts or max((counts[v["source_ip"]] for v in top),default=0)==max(counts.values())))
    if {r["end_ms"] for r in summary} != ends:
        raise RuntimeError("Incomplete metrics snapshot")
    with (R/f"{label}_sketches.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=summary[0])
        writer.writeheader()
        writer.writerows(summary)
    print(label,len(summary),"windows, maximum HLL error",max(r["hll_error_pct"] for r in summary),
          "dominant IP present",sum(r["dominant_present"] for r in summary))
    return all(r["exact_counts"] and not r["cms_underestimates"] and
               not r["space_saving_violations"] for r in summary)


if __name__=="__main__":
    feed = list(outputs())
    ok = [evaluate(label, feed) for label in sys.argv[1:]]
    sys.exit(0 if ok and all(ok) else 1)
