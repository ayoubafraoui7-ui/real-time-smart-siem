"""Audit hors ligne du jeu figé de l'étape 109. Aucun accès Kafka."""
import csv
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from statistics import mean, median, quantiles
from uuid import NAMESPACE_URL, uuid5

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from flink.preprocessing import validate_log

R = ROOT / "results"


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def lines(kind):
    with (R / f"{kind}_after_recovery.jsonl").open(encoding="utf-8-sig") as f:
        yield from (s for s in f if s.strip())


def duplicates(ids):
    counts = Counter(ids)
    return {k: n for k, n in counts.items() if n > 1}


def latency(values):
    if not values:
        return {"n": 0}
    q = quantiles(values, n=100, method="inclusive") if len(values) > 1 else values * 99
    return dict(n=len(values), minimum=min(values), mean=mean(values),
                median=median(values), p95=q[94], p99=q[98], maximum=max(values))


def expected(events):
    """Oracle indépendant pour l'IP isolée en échec, une seule cible."""
    result = {}
    last = {}
    ordered = sorted(events, key=lambda e: (e["event_time_ms"], e["event_id"]))
    if not ordered:
        return result
    for end in range(ordered[0]["event_time_ms"] // 10000 * 10000 + 10000,
                     ordered[-1]["event_time_ms"] + 60001, 10000):
        batch = [e for e in ordered if end - 60000 <= e["event_time_ms"] < end]
        for n, kind in [(3, "REPEATED_FAILURES"), (5, "BRUTE_FORCE"), (20, "CRITICAL_BRUTE_FORCE")]:
            if len(batch) >= n and end - last.get(kind, -60000) >= 60000:
                last[kind] = end
                eid = batch[n - 1]["event_id"]
                aid = str(uuid5(NAMESPACE_URL, f"{eid}:{kind}"))
                result[aid] = [kind, end, n, eid]
    return result


def main():
    checkpoints = {}
    for phase in ("before_failure", "after_failure", "after_recovery"):
        data = read(R / f"checkpoints_{phase}.json")
        latest = data["latest"]
        checkpoints[phase] = dict(counts=data["counts"], restored=latest.get("restored"),
                                  completed=latest.get("completed"))
    runs = [read(p) for p in R.glob("live_benchmark_100_*.json")]
    runs = [b for b in runs if b["target_duration_seconds"] == 60]
    # Match the checkpoint in flight during the experiment, even with future 60 s runs.
    instant = checkpoints["after_failure"]["completed"]["trigger_timestamp"] / 1000
    b, = [run for run in runs if datetime.fromisoformat(run["started_at"]).timestamp()
          <= instant <= datetime.fromisoformat(run["finished_at"]).timestamp()]
    ids = set(b["attack_event_ids"])
    valid, invalid = [], 0
    for s in lines("input"):
        e, error = validate_log(s)
        if error:
            invalid += 1
        else:
            valid.append(e)
    attacks = [e for e in valid if e["event_id"] in ids]
    found = {e["event_id"] for e in attacks}
    beats = [e for e in valid if e["username"] == "heartbeat_" + b["run_id"]]
    alerts = [json.loads(s) for s in lines("alerts")]
    selected = sorted([a for a in alerts if a["event_id"] in ids], key=lambda a: a["detected_at"])
    first = {}
    for a in selected:
        first.setdefault(a["alert_id"], a)
    oracle = expected(attacks)
    actual = {k: [a["alert_type"], a["window_end_ms"], a["failure_count"], a["event_id"]]
              for k, a in first.items()}
    produced = {e["event_id"]: datetime.fromisoformat(e["produced_at"]) for e in attacks}

    def delays(rows):
        return latency([(datetime.fromisoformat(a["detected_at"]) - produced[a["event_id"]]).total_seconds()
                        for a in rows if a["event_id"] in produced])

    start = int(datetime.fromisoformat(b["started_at"]).timestamp() * 1000)
    stop = int(datetime.fromisoformat(b["finished_at"]).timestamp() * 1000)
    counts = defaultdict(Counter)
    for e in valid:
        t = e["event_time_ms"]
        for end in range(t // 10000 * 10000 + 10000, t + 60001, 10000):
            counts[end][e["status"]] += 1
    metrics = defaultdict(list)
    for s in lines("metrics"):
        m = json.loads(s)
        metrics[m["window_start_ms"], m["window_end_ms"]].append(m)
    rows = []
    for end in range(start // 10000 * 10000 + 10000, stop + 60001, 10000):
        batch = metrics[end - 60000, end]
        c = counts[end]
        truth = [sum(c.values()), c["FAILED"], c["SUCCESS"]]
        values = [[m[k] for k in ("total_events", "total_failed", "total_success")] for m in batch]
        rows.append(dict(end_ms=end, copies=len(batch), expected=truth, observed=values,
                         all_match=bool(batch) and all(v == truth for v in values)))
    with (R / "recovery_windows.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    report = dict(benchmark={k: v for k, v in b.items() if k != "attack_event_ids"},
                  valid=len(valid), invalid=invalid, attack_ids=len(ids), found=len(found),
                  missing=sorted(ids - found), heartbeats=len(beats),
                  duplicate_input=duplicates(e["event_id"] for e in valid),
                  historical_duplicates=duplicates(a["alert_id"] for a in alerts if a["event_id"] not in ids),
                  run_duplicates=duplicates(a["alert_id"] for a in selected),
                  alert_rows=len(selected), expected=oracle, observed=actual,
                  parity=oracle == actual and ids == found, first_seconds=delays(first.values()),
                  all_seconds=delays(selected), windows=rows,
                  repeated_windows_global=sum(len(v) > 1 for v in metrics.values()),
                  checkpoints=checkpoints,
                  scope="Identifiants de charge normale absents. Les totaux ne prouvent pas l'intégrité individuelle.")
    (R / "recovery_report.json").write_text(json.dumps(report, indent=2), encoding="utf8")
    summary = (f"{b['run_id']} | Kafka {b['acknowledged_events']}/{b['target_events']} | "
               f"attaques {len(found)}/{len(ids)} | heartbeats {len(beats)}\n"
               f"Alertes {len(selected)}, uniques {len(first)}, parité {report['parity']}, "
               f"copies supplémentaires hors test {sum(n-1 for n in report['historical_duplicates'].values())}\n"
               f"Fenêtres conformes {sum(r['all_match'] for r in rows)}/{len(rows)}, "
               f"répétées {sum(r['copies'] > 1 for r in rows)} | "
               f"latences premières émissions (s) {report['first_seconds']}\n{report['scope']}")
    (R / "recovery_summary.txt").write_text(summary, encoding="utf8")
    print(summary)


if __name__ == "__main__":
    main()
