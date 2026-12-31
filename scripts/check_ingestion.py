"""Validate a producer's JSONL export against the SIEM contract, offline."""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from flink.preprocessing import validate_log
from flink.metrics_aggregator import MetricsAggregator


def inspect_logs(path):
    metrics = MetricsAggregator()
    seen = set()
    invalid = duplicates = 0
    examples = []
    with path.open(encoding="utf-8-sig") as f:
        for number, line in enumerate(f, 1):
            event, error = validate_log(line)
            if error:
                invalid += 1
                if len(examples) < 10:
                    examples.append({"line":number, "error":error})
                continue
            duplicates += event["event_id"] in seen
            seen.add(event["event_id"])
            metrics.update(event)
    return dict(invalid=invalid, examples=examples, duplicate_ids=duplicates,
                unique_ids=len(seen), **metrics.get_metrics())


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    report = inspect_logs(args.path)
    if args.out:
        with args.out.open("x", encoding="utf8") as f:
            json.dump(report, f, indent=2)
    print(json.dumps({k:v for k,v in report.items() if k not in ("cms_comparison","approximate_top_k")}, indent=2))
    sys.exit(int(bool(report["invalid"] or report["duplicate_ids"] or not report["total_events"])))
