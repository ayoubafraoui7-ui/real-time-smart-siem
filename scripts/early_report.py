"""Compare only identical triggering events. Never count a warning as a final alert."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.live_report import R, read, outputs, timestamp, latency


def compare(label):
    report = read(R/f"{label}_report.json")
    manifest = read(next(R.glob("live_benchmark_*_"+report["run"]+".json")))
    ids = set(manifest["attack_event_ids"])
    records = [a for a in outputs(["security-prealerts"]) if a["event_id"] in ids]
    first = {}
    for a in sorted(records, key=lambda a:a["detected_at"]):
        first.setdefault(a["prealert_id"], a)
    final = {}
    for a in sorted(report["alerts"], key=lambda a:a["detected_at"]):
        final.setdefault((a["alert_type"], a["event_id"]), a)
    pairs = []
    delays = []
    for a in first.values():
        delay = timestamp(a["detected_at"])-timestamp(a["produced_at"])
        delays.append(delay)
        match = final.get((a["alert_type"],a["event_id"]))
        if match:
            pairs.append(dict(rule=a["alert_type"], event_id=a["event_id"], early_s=delay,
                              final_s=timestamp(match["detected_at"])-timestamp(a["produced_at"])))
    summary = dict(run=report["run"], prealerts=len(first), copies=len(records)-len(first),
                   early_s=latency(delays), paired=len(pairs),
                   paired_early_s=latency([p["early_s"] for p in pairs]),
                   paired_final_s=latency([p["final_s"] for p in pairs]))
    (R/f"{label}_early.json").write_text(json.dumps(dict(summary, pairs=pairs, records=records),indent=2))
    print("Préalertes IP", summary)
    return summary


if __name__ == "__main__":
    compare(sys.argv[1])
