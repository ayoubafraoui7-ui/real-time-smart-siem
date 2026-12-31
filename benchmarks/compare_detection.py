"""Reproducible comparison of first candidates in a single 60 second window."""
import csv
import json
import random
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from flink.detectors.indexed import detect, ORDER
from flink.detectors.detection_rules import DetectionRules
from flink.detectors.alert_manager import AlertManager
from flink.windows import SlidingWindow


def reference(events, branch):
    groups = defaultdict(list)
    for e in events:
        groups[e["username" if branch == "USER" else "source_ip"]].append(e)
    seen = set()
    rules = DetectionRules()
    manager = AlertManager()
    for group in groups.values():
        window = SlidingWindow()
        for e in sorted(group, key=ORDER):
            window.add(e)
            for d in rules.evaluate(e, window):
                kind = d["alert_type"]
                if (kind == "DISTRIBUTED_ATTACK") != (branch == "USER"):
                    continue
                key = manager._get_key(e, kind)
                if key not in seen:
                    seen.add(key)
                    yield e, d, list(key[1:])


def sample(size, skew, seed=42):
    rng = random.Random(seed)
    events = []
    for i in range(size):
        ip = 0 if skew and rng.random() < .8 else rng.randrange(size)
        events.append(dict(event_time_ms=rng.randrange(60)*1000, event_id=str(i),
                           source_ip=str(ip), username=str(rng.randrange(8)),
                           status=rng.choice(["FAILED", "FAILED", "SUCCESS"]), service=rng.choice(["SSH","WEB"])))
    return events


def candidates(fn, events):
    return sorted((d["alert_type"], scope, e["event_id"], d)
                  for branch in ("IP", "USER") for e, d, scope in fn(events, branch))


def main():
    results = []
    for skew in (False, True):
        for n in (100, 500, 1000, 2000):
            events = sample(n, skew)
            times = defaultdict(list)
            for i in range(3):
                outputs = []
                for fn in ([reference, detect] if i % 2 == 0 else [detect, reference]):
                    start = perf_counter()
                    outputs.append(candidates(fn, events))
                    times[fn].append((perf_counter() - start) * 1000)
                assert outputs[0] == outputs[1]
            old, new = median(times[reference]), median(times[detect])
            results.append(dict(skew=skew, n=n, old_ms=old, new_ms=new, speedup=old/new,
                                candidates=len(outputs[0])))
    path = ROOT / "results" / "detection_comparison"
    path.with_suffix(".json").write_text(json.dumps(results, indent=2))
    with path.with_suffix(".csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=results[0])
        writer.writeheader()
        writer.writerows(results)
    print(results[-1])


if __name__ == "__main__":
    main()
