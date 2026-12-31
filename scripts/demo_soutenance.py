"""Controlled live outage for a dedicated test cluster."""
import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from benchmarks.observe import get
from scripts.live_report import R, read, rows, timestamp, latency, analyze, outputs
from scripts.idempotent_view import project
from kafka import KafkaConsumer, TopicPartition


def watch_alerts():
    consumer = KafkaConsumer(bootstrap_servers="localhost:9092", group_id=None,
                             enable_auto_commit=False)
    parts = [TopicPartition(topic, p) for topic in ("security-prealerts","security-alerts")
             for p in consumer.partitions_for_topic(topic)]
    consumer.assign(parts)
    for p, offset in consumer.end_offsets(parts).items():
        consumer.seek(p, offset)
    return consumer


def show_alerts(consumer):
    for part, batch in consumer.poll(timeout_ms=50).items():
        for message in batch:
            a = json.loads(message.value)
            if a.get("source_ip") == "10.250.255.250":
                phase = "PRÉALERTE" if part.topic == "security-prealerts" else "DÉFINITIVE"
                delay = timestamp(a["detected_at"])-timestamp(a["timestamp"])
                print(f"{phase} | {a['alert_type']} | {a['failure_count']} échecs "
                      f"| événement -> détection {delay:.2f} s", flush=True)


def status(s, initial):
    running = sum(v[0] == "RUNNING" for v in s["vertices"].values())
    cp = s["checkpoint"] or {}
    print(f"T+{s['time']-initial['time']:4.0f}s | Kafka +{sum(s['end'])-sum(initial['end']):5} "
          f"| retard {sum(s['lag']):5} | opérateurs {running}/{len(s['vertices'])} "
          f"| checkpoint {cp.get('id','-')} | restaurations "
          f"{s['counts']['restored']-initial['counts']['restored']}", flush=True)


def verdict(label, target=18000):
    r = read(R/f"{label}_report.json")
    fault = read(R/f"{label}_fault.json")
    cp = fault["checkpoint"]
    print(f"Checkpoint restauré {fault['restored']['id']} | opérateurs actifs après "
          f"{fault['running']-fault['start']:.3f} s | checkpoint complet après "
          f"{cp['latest_ack_timestamp']/1000-fault['start']:.3f} s")
    print(f"Retard maximal {r['peak_lag']}, final {r['final_lag']} | "
          f"fenêtres exactes {r['matched_windows']}/{r['window_count']} | "
          f"alertes distinctes {r['distinct']}/{r['expected']}")
    print(f"Copies d'alertes {r['extra_alerts']} | fenêtres répétées {r['repeated_windows']}")
    for branch, audit in r["load_audit"].items():
        print(f"{branch} | {audit['unique']} identifiants, {audit['missing']} manquants, "
              f"{audit['extra']} occurrences supplémentaires")
    with sqlite3.connect(":memory:") as db:
        first = project(db, r)
        second = project(db, r)
    print("Après deux imports SQLite", second)
    return (first == second == {"alerts": r["expected"], "counters": r["window_count"]}
            and r["alert_parity"] and r["expected"] > 0 and r["restarts"] == 1
            and r["final_lag"] == r["errors"] == 0 and not any(r["input_check"].values())
            and r["matched_windows"] == r["window_count"] > 0
            and cp["num_subtasks"] == cp["num_acknowledged_subtasks"] > 0
            and r["unique_offsets"] == r["unique_ids"] == target+75
            and all(r["load_audit"][k]["unique"] == target for k in ("IP","USER")))


def live(rehearsal=False, rate=50):
    shell = shutil.which("pwsh") or shutil.which("powershell.exe")
    if not shell:
        raise SystemExit("PowerShell indisponible.")
    job, = [j["jid"] for j in get("overview")["jobs"] if j["state"] == "RUNNING"]
    vertices = get(job)["vertices"]
    for name in ("Buffered Sketch Aggregation", "Provisional IP Thresholds"):
        if not any(name in v["name"] for v in vertices):
            raise SystemExit("Profil buffered avec SIEM_EARLY=1 requis.")
    label = "demo_"+uuid4().hex[:10]
    print(f"DIRECT | {label} | job {job} | sauvegarde avant la panne", flush=True)
    out = subprocess.check_output(["docker","exec","siem-flink-jobmanager","flink","savepoint",
                                   job,"file:///opt/siem/savepoints"], text=True)
    name, = re.findall(r"/opt/siem/savepoints/(savepoint-[a-f0-9-]+)", out)
    save = ROOT/"savepoints"/name
    if not (save/"_metadata").is_file():
        raise SystemExit("Sauvegarde non vérifiée.")
    print(f"Sauvegarde vérifiée {name} | {rate} év./s pendant 180 s puis 75 heartbeats", flush=True)
    log = R/f"{label}.log"
    samples = R/f"{label}.jsonl"
    fault = None
    initial = last = None
    from contextlib import closing
    with log.open("x") as f, closing(watch_alerts()) as monitor:
        observer = subprocess.Popen([sys.executable,"benchmarks/observe.py",label,str(rate),
                                     "--duration","180"], stdout=f, stderr=subprocess.STDOUT,
                                    env=dict(os.environ, SIEM_LINGER_MS="40", SIEM_COMPRESSION="none"))
        while observer.poll() is None:
            if monitor is not None:
                try:
                    show_alerts(monitor)
                except Exception as exc:
                    print("Lecture des alertes interrompue", exc, flush=True)
                    monitor = None
            if samples.exists():
                lines = samples.read_text().splitlines()
                if lines and lines[-1].endswith("}"):
                    s = json.loads(lines[-1])
                    if "lag" in s and last != s["time"]:
                        initial = initial or s
                        status(s, initial)
                        last = s["time"]
                        if fault is None and 78 <= last-initial["time"] <= 95 and s["job"] == job:
                            print("Contrôle avant panne du TaskManager", flush=True)
                            fault = subprocess.Popen([shell,"-NoProfile","-Command",
                                "& ./scripts/measure_failure.ps1 -JobId "+job+" -Label "+label+
                                " -Savepoint savepoints/"+name+" -Rate "+str(rate)+" -Confirm:$false "+
                                ("-PauseSeconds 10" if rehearsal else "-Manual")])
            time.sleep(1)
    if observer.returncode or fault is None or fault.wait() or not (R/f"{label}_fault.json").exists():
        raise SystemExit(f"Panne ou observation non validée. Consulter {log}")
    run, = re.findall(r"Run ID: ([a-f0-9]+)",log.read_text(encoding="ascii", errors="replace"))
    print("Contrôle des offsets, fenêtres et alertes…", flush=True)
    analyze(label, run, list(outputs()))
    return label


if __name__ == "__main__":
    os.chdir(ROOT)
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", required=True, action="store_true", help="Arrêt réel du TaskManager par A puis R")
    parser.add_argument("--rehearsal", action="store_true", help="Panne réelle de 10 secondes sans touches")
    parser.add_argument("--rate", type=int, choices=(25,50,100), default=50)
    args = parser.parse_args()
    label = live(args.rehearsal, args.rate)
    from scripts.early_report import compare
    compare(label)
    if not verdict(label, args.rate*180):
        raise SystemExit("Reprise non validée. Examiner le rapport.")
    print("Reprise validée sur cet essai | AT_LEAST_ONCE")
