"""Sample REST counters, Kafka committed lag and Docker stats during a live run."""
import argparse
import json
import subprocess
import sys
import time
import threading
from pathlib import Path
from urllib.request import urlopen

from kafka import KafkaConsumer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]


def get(path):
    with urlopen("http://localhost:8081/jobs/" + path, timeout=5) as f:
        return json.load(f)


def resources(path, done):
    with path.open("x") as out:
        while not done.is_set():
            result = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}",
                                     "siem-kafka", "siem-flink-taskmanager", "siem-flink-jobmanager"],
                                    capture_output=True, text=True)
            print(json.dumps([time.time(), [json.loads(x) for x in result.stdout.splitlines()]]),
                  file=out, flush=True)
            done.wait(5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("label")
    parser.add_argument("rate", type=int)
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--next-rates", type=int, nargs="+")
    parser.add_argument("--confirm-lag", action="store_true")
    parser.add_argument("--guard", action="store_true",
                        help="Apply ramp safety checks to a single steady rate")
    args = parser.parse_args()
    job, = [j["jid"] for j in get("overview")["jobs"] if j["state"] == "RUNNING"]
    c = KafkaConsumer(bootstrap_servers="localhost:9092", group_id="siem-flink-processing",
                      enable_auto_commit=False, request_timeout_ms=15000)
    parts = [TopicPartition("auth-logs", i) for i in range(3)]
    base = ROOT / "results" / args.label
    done = threading.Event()
    with base.with_suffix(".jsonl").open("x") as out:
        threading.Thread(target=resources, args=(base.with_suffix(".stats"), done), daemon=True).start()
        process = None
        finished = zero = None
        while True:
            now = time.time()
            try:
                vertices = get(job)["vertices"]
                cp = get(job + "/checkpoints")
                ends = c.end_offsets(parts)
                lag = [ends[p] - c.committed(p) for p in parts]
                sample = dict(time=now, job=job, lag=lag, end=list(ends.values()), counts=cp["counts"],
                              checkpoint=cp["latest"]["completed"], restored=cp["latest"]["restored"],
                              vertices={(v["name"].split(" -> ")[0] if not v["name"].startswith("_stream_key_by")
                                         else v["name"] + "-" + v["id"]): [v["status"], v["metrics"]["read-records"],
                                        v["metrics"]["accumulated-backpressured-time"],
                                        v["metrics"]["accumulated-busy-time"]] for v in vertices})
                print(json.dumps(sample), file=out, flush=True)
                if process is None:
                    if any(lag):
                        raise SystemExit("Nonzero initial lag")
                    process = subprocess.Popen([sys.executable, "-u", str(ROOT / "benchmarks/benchmark_live_pipeline.py"),
                                                "--rate", str(args.rate), "--duration", str(args.duration)] +
                                               (["--samples", str(base.with_suffix(".jsonl"))]
                                                if args.guard or args.next_rates or args.confirm_lag else []) +
                                               (["--confirm-lag"] if args.confirm_lag else []) +
                                               (["--next-rates", *map(str, args.next_rates)]
                                                if args.next_rates else []))
                if process.poll() is not None:
                    finished = finished or now
                    zero = None if any(lag) else zero or now
                    if zero or now - finished > 360:
                        break
            except Exception as exc:
                print(json.dumps(dict(time=now, error=str(exc))), file=out, flush=True)
                if process is None or (process.poll() is not None and now - (finished or now) > 360):
                    raise
                if process.poll() is not None:
                    finished = finished or now
            time.sleep(3)
    done.set()
    c.close()
    sys.exit(process.returncode)


if __name__ == "__main__":
    main()
