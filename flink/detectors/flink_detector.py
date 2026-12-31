import json
import os
import threading
from pathlib import Path

from pyflink.datastream.functions import ProcessWindowFunction

from flink.config import WINDOW_SLIDE_SECONDS
from flink.detectors.indexed import detect


class SecurityDetectionFunction(ProcessWindowFunction):
    def __init__(self, branch, audit=False):
        self.branch = branch
        self.audit = audit

    def process(self, key, context, elements):
        window = context.window()
        events = [json.loads(value) for value in elements]
        for event, detection, scope in detect(events, self.branch):
            yield json.dumps(dict(event=event, detection=detection,
                                  alert_key=json.dumps([detection["alert_type"], *scope]),
                                  window_start_ms=window.start, window_end_ms=window.end))
        if self.audit:
            # Once per branch in the earliest scheduled window. Replay remains visible.
            ids = [e["event_id"] for e in events
                   if e["event_time_ms"] >= window.end - WINDOW_SLIDE_SECONDS * 1000]
            if ids:
                directory = Path("/opt/siem/results/audit")
                directory.mkdir(exist_ok=True, parents=True)
                with (directory / f"{self.branch}-{os.getpid()}-{threading.get_ident()}.jsonl").open("a") as f:
                    f.write(json.dumps([window.end, ids]) + "\n")
