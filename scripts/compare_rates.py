"""Measure stage-specific trends and window correctness from archived evidence."""
import csv
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.capacity import trends
from scripts.live_report import R, rows, read, timestamp, latency


def summarize(label):
    report = read(R/f"{label}_report.json")
    run = report["run"]
    manifest, = [read(p) for p in R.glob(f"live_benchmark_*_{run}.json")]
    samples = [s for s in rows(R/f"{label}.jsonl") if "lag" in s]
    stages = manifest.get("stages") or [dict(rate=manifest["target_rate"],
        start=timestamp(manifest["started_at"]), end=timestamp(manifest["finished_at"]),
        attempted=manifest["target_events"], stopped=False)]
    attempted = sum(stage["attempted"] for stage in stages)
    acknowledged = manifest["acknowledged_events"]
    complete = (attempted == acknowledged == manifest["submitted_events"]
                and manifest["heartbeat_acknowledged"] == 75
                and report["unique_offsets"] == report["unique_ids"] == attempted + 75)
    for stage in stages:
        start, end = stage["start"], stage["end"]
        rate = stage["rate"]
        window_results = [w for t,w in report["windows"].items() if start < int(t)/1000 <= end]
        alerts = [a for a in report["alerts"] if start < a["window_end_ms"]/1000 <= end]
        overall_delays = latency([timestamp(a["detected_at"]) - timestamp(a["timestamp"]) for a in alerts])
        delays = latency([timestamp(a["detected_at"])-a["window_end_ms"]/1000 for a in alerts])
        mids = [s for s in samples if start <= s["time"] <= end]
        trend = trends(samples, start, end)
        slope = trend.get("committed_lag_slope_eps")
        slow = min(trend.get("branch_input_eps",{}).values(),default=None)
        exact = sum(w["match"] for w in window_results)
        integrity = (complete and report["alert_parity"] and not report["extra_alerts"] and report["final_lag"]==0
                     and not any(report["input_check"].values()) and not report["errors"]
                     and report["matched_windows"] == report["window_count"] and not report["failed"]
                     and report["completed"] > 0 and not report["restarts"] and report["load_audit"]
                     and all(v["unique"] == attempted and not v["missing"] and not v["extra"]
                             for v in report["load_audit"].values()))
        yield dict(label=label, run=run, target=rate, duration_s=round(end-start,2),
                   linger_ms=manifest.get("linger_ms",10), compression=manifest.get("compression","gzip"),
                   run_delivery_pct=round(100*acknowledged/attempted,2),
                   run_plan_pct=round(100*attempted/manifest["target_events"],2),
                   stopped=stage["stopped"], attempted=stage["attempted"], sent_eps=round(stage["attempted"]/(end-start),2),
                   slow_branch_eps=slow, lag_slope=slope, peak_lag=max((sum(s["lag"]) for s in mids),default=None),
                   alerts=len(alerts), mean_event_to_alert_s=overall_delays.get("mean"),
                   mean_after_close_s=delays.get("mean"), p95_after_close_s=delays.get("p95"),
                   exact_windows=exact, windows=len(window_results), integrity=bool(integrity),
                   passed=bool(integrity and not stage["stopped"] and trend["usable"] and
                               .98 <= stage["attempted"]/(end-start)/rate <= 1.02 and
                               slow >= .95*rate and slope <= .05*rate))


if __name__=="__main__":
    data = [item for label in sys.argv[1:] for item in summarize(label)]
    with (R/"rates_comparison.csv").open("w",newline="") as f:
        writer=csv.DictWriter(f,fieldnames=data[0])
        writer.writeheader()
        writer.writerows(data)
    print(json.dumps(data,indent=2))
