"""Provisional IP thresholds, evaluated in arrival order, before window close."""
from datetime import datetime, timezone
from uuid import uuid5, NAMESPACE_URL

from flink.config import (REPEATED_FAILURES_THRESHOLD, BRUTE_FORCE_THRESHOLD,
                          CRITICAL_FAILURES_THRESHOLD, ALERT_COOLDOWN_SECONDS)
from flink.window_buffer import open_ends, SIZE

RULES = ((REPEATED_FAILURES_THRESHOLD, "REPEATED_FAILURES", "MEDIUM"),
         (BRUTE_FORCE_THRESHOLD, "BRUTE_FORCE", "HIGH"),
         (CRITICAL_FAILURES_THRESHOLD, "CRITICAL_BRUTE_FORCE", "CRITICAL"))
COOLDOWN = ALERT_COOLDOWN_SECONDS * 1000


def advance(state, event, watermark):
    """One state per IP. Only count windows still eligible in the final branch."""
    ends = open_ends(event["event_time_ms"], watermark)
    if not ends or event["status"] != "FAILED":
        return state, []
    counts, last, expiry = state or ({}, {}, 0)
    counts = {end: n for end, n in counts.items() if end-1 > watermark}
    for end in ends:
        counts[end] = counts.get(end, 0) + 1
    last = last.copy()
    alerts = []
    # Use the earliest eligible window containing the observed threshold.
    for threshold, kind, severity in RULES:
        for end in ends:
            if counts[end] < threshold:
                continue
            if kind in last and end - last[kind] < COOLDOWN:
                break
            last[kind] = end
            identity = f"early:{event['source_ip']}:{kind}:{end}"
            alerts.append(dict(
                prealert_id=str(uuid5(NAMESPACE_URL, identity)), phase="PROVISIONAL",
                source_ip=event["source_ip"], event_id=event["event_id"],
                timestamp=event["timestamp"], produced_at=event["produced_at"],
                detected_at=datetime.now(timezone.utc).isoformat(), alert_type=kind,
                severity=severity, failure_count=counts[end], threshold=threshold,
                window_start_ms=end-SIZE, window_end_ms=end))
            break
    return (counts, last, max(expiry, ends[-1]-1, max(last.values(), default=0)+COOLDOWN)), alerts
