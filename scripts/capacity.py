"""Diagnostic de régime établi sur une campagne sans panne, hors heartbeats."""
import json
import sys
from statistics import linear_regression
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.live_report import R, read, rows, timestamp, analyze, outputs


def trends(samples, begin, finish):
    # Fit trends instead of subtracting two arbitrary counter refreshes.
    steady = [s for s in samples if begin + 30 <= s["time"] <= finish]
    if len(steady) < 10 or steady[-1]["time"] - steady[0]["time"] < 60:
        return {"usable": False, "reason": "interval_too_short"}
    if steady[-1]["counts"]["restored"] != steady[0]["counts"]["restored"]:
        return {"usable": False, "reason": "recovery"}
    times = [s["time"] - begin for s in steady]
    def slope(values):
        return round(linear_regression(times, values).slope, 3)
    names = [k for k in steady[0]["vertices"] if "Detection" in k or "Aggregation" in k]
    if len(names) != 3 or any(s["vertices"][k][0] != "RUNNING" for s in steady for k in names):
        return {"usable": False, "reason": "branch_unavailable"}
    rates = {k: slope([s["vertices"][k][1] for s in steady]) for k in names}
    return dict(usable=True, seconds=round(times[-1]-times[0], 2), samples=len(times),
                branch_input_eps=rates, kafka_end_eps=slope([sum(s["end"]) for s in steady]),
                committed_lag_slope_eps=slope([sum(s["lag"]) for s in steady]))


def evaluate(label, run):
    manifest, = [read(p) for p in R.glob(f"live_benchmark_*_{run}.json")]
    report = analyze(label, run, list(outputs()))
    samples = [s for s in rows(R / f"{label}.jsonl") if "lag" in s]
    trend = trends(samples, timestamp(manifest["started_at"]), timestamp(manifest["finished_at"]))
    rate = manifest["target_rate"]
    checks = {
        "complete_load": (manifest["acknowledged_events"] == manifest["target_events"]
                          and report["unique_ids"] == report["unique_offsets"] == manifest["target_events"] + 75
                          and not report["errors"] and not any(report["input_check"].values())),
        "audit": bool(report["load_audit"]) and all(
            x["unique"] == manifest["target_events"] and x["extra"] == 0 for x in report["load_audit"].values()),
        "windows": report["matched_windows"] == report["window_count"] > 0,
        "alerts": report["alert_parity"] and report["expected"] > 0,
        "recovery_free": not report["restarts"] and not report["failed"] and report["completed"] > 0,
        "drained": report["final_lag"] == 0 and report["catchup_s"] is not None,
        "producer": abs(report["producer"] / rate - 1) <= .02,
        "branches": trend["usable"] and min(trend["branch_input_eps"].values()) >= .95*rate,
        "lag": trend["usable"] and trend["committed_lag_slope_eps"] <= .05*rate,
    }
    result = dict(label=label, run=run, target=rate, trend=trend, checks=checks,
                  passed_this_run=all(checks.values()))
    (R / f"{label}_capacity.json").write_text(json.dumps(result, indent=2))
    return result


if __name__ == "__main__":
    print(json.dumps(evaluate(*sys.argv[1:]), indent=2))
