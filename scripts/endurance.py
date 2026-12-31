"""Evaluate longer load tests from archived Flink samples and reconciled records."""
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.compare_rates import summarize
from scripts.live_report import R, rows, read
from scripts.capacity import trends


def evaluate_stage(row, stage, samples):
    start, end, rate = stage["start"], stage["end"], stage["rate"]
    # trends removes 30 seconds of warmup. Keep exactly the second half here.
    tail = trends(samples, (start + end) / 2 - 30, end)
    slope = tail.get("committed_lag_slope_eps")
    slow = min(tail.get("branch_input_eps", {}).values(), default=None)
    times = [start] + [s["time"] for s in samples if start <= s["time"] <= end] + [end]
    gap = max(b-a for a,b in zip(times,times[1:]))
    passed = (row["passed"] and end-start >= 299 and gap <= 15
              and row["windows"] >= 29 and row["alerts"] > 0
              and tail["usable"] and slope <= .05*rate and slow >= .95*rate)
    return dict(row, tail_branch_eps=slow, tail_lag_slope=slope,
                max_gap_s=round(gap,2), endurance_passed=passed)


def evaluate(label):
    samples = [s for s in rows(R/f"{label}.jsonl") if "lag" in s]
    run = read(R/f"{label}_report.json")["run"]
    manifest, = [read(p) for p in R.glob(f"live_benchmark_*_{run}.json")]
    for row, stage in zip(summarize(label), manifest["stages"], strict=True):
        yield evaluate_stage(row, stage, samples)


if __name__ == "__main__":
    data = [item for label in sys.argv[1:] for item in evaluate(label)]
    with (R/"endurance.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f,fieldnames=data[0])
        writer.writeheader()
        writer.writerows(data)
    print("Validated targets (events/s):", [d["target"] for d in data if d["endurance_passed"]])
