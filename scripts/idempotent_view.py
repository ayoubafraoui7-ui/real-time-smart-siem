"""Local projection of audited alert payloads and exact counters, for the dashboard team."""
import json
import sqlite3
import sys
from pathlib import Path

R = Path(__file__).resolve().parents[1] / "results"


def project(db, report):
    run = report["run"]
    with db:
        db.execute("""CREATE TABLE IF NOT EXISTS alerts (
            alert_id TEXT PRIMARY KEY, run TEXT, detected_at TEXT, payload TEXT)""")
        db.execute("""CREATE TABLE IF NOT EXISTS counters (
            run TEXT, metric_type TEXT, start_ms INTEGER, end_ms INTEGER,
            total INTEGER, failed INTEGER, success INTEGER,
            PRIMARY KEY(run,metric_type,start_ms,end_ms))""")
        for alert in report["alerts"]:
            db.execute("""INSERT INTO alerts VALUES (?,?,?,?)
                ON CONFLICT(alert_id) DO UPDATE SET detected_at=excluded.detected_at,
                payload=excluded.payload WHERE excluded.detected_at < alerts.detected_at""",
                (alert["alert_id"], run, alert["detected_at"], json.dumps(alert)))
        for end, window in report["windows"].items():
            key = (run, "OPTIMIZED_WINDOW_METRICS", int(end)-60000, int(end))
            for values in window["observed"]:
                db.execute("INSERT OR IGNORE INTO counters VALUES (?,?,?,?,?,?,?)", (*key,*values))
                stored = db.execute("""SELECT total, failed, success FROM counters
                    WHERE run=? AND metric_type=? AND start_ms=? AND end_ms=?""", key).fetchone()
                if tuple(values) != stored:
                    raise ValueError(f"Divergent counters for {key}")
    return {table:db.execute(f"SELECT COUNT(*) FROM {table} WHERE run=?", (run,)).fetchone()[0]
            for table in ("alerts", "counters")}


if __name__ == "__main__":
    db = sqlite3.connect(R / "audited_view.sqlite")
    for label in sys.argv[1:]:
        report = json.loads((R / f"{label}_report.json").read_text())
        first = project(db, report)
        assert project(db, report) == first
        print(label, first)
    db.close()
