"""Exact rules within one half-open Flink window. No cross-window state."""
from collections import Counter, defaultdict
from operator import itemgetter
from zlib import crc32

from flink.config import (BRUTE_FORCE_THRESHOLD, CRITICAL_FAILURES_THRESHOLD,
                          DISTRIBUTED_ATTACK_THRESHOLD, PASSWORD_SPRAYING_THRESHOLD,
                          REPEATED_FAILURES_THRESHOLD)

ORDER = itemgetter("event_time_ms", "event_id")


def bucket(value, shards):
    # Stable across Python workers. Full identities are used for every comparison.
    return f"bucket:{crc32(value.encode('utf8')) % shards}" if shards else value


def detect(events, branch):
    """Return the first candidate per alert key, with the original tie break."""
    by_key = defaultdict(list)
    user = branch == "USER"
    field = "username" if user else "source_ip"
    for event in events:
        if not user or event["status"] == "FAILED":
            by_key[event[field]].append(event)
    for key, group in by_key.items():
        if len(group) < (DISTRIBUTED_ATTACK_THRESHOLD if user else REPEATED_FAILURES_THRESHOLD):
            continue
        distinct = set()
        pairs = Counter()
        emitted = set()
        n = 0
        for e in sorted(group, key=ORDER):
            if user:
                n += 1
                distinct.add(e["source_ip"])
                if len(distinct) >= DISTRIBUTED_ATTACK_THRESHOLD:
                    yield e, dict(alert_type="DISTRIBUTED_ATTACK", severity="HIGH",
                                  failure_count=n, unique_ips=len(distinct)), [key]
                    break
                continue
            pair = e["username"], e["service"]
            if e["status"] == "SUCCESS":
                if pairs[pair] >= BRUTE_FORCE_THRESHOLD and pair not in emitted:
                    emitted.add(pair)
                    yield e, dict(alert_type="SUCCESS_AFTER_FAILURES", severity="CRITICAL",
                                  failure_count=pairs[pair]), [key, *pair]
                continue
            n += 1
            pairs[pair] += 1
            distinct.add(e["username"])
            if n == REPEATED_FAILURES_THRESHOLD:
                yield e, dict(alert_type="REPEATED_FAILURES", severity="MEDIUM", failure_count=n), [key]
            elif n == BRUTE_FORCE_THRESHOLD:
                yield e, dict(alert_type="BRUTE_FORCE", severity="HIGH", failure_count=n), [key]
            elif n == CRITICAL_FAILURES_THRESHOLD:
                yield e, dict(alert_type="CRITICAL_BRUTE_FORCE", severity="CRITICAL", failure_count=n), [key]
            if len(distinct) >= PASSWORD_SPRAYING_THRESHOLD and "spray" not in emitted:
                emitted.add("spray")
                yield e, dict(alert_type="PASSWORD_SPRAYING", severity="HIGH",
                              failure_count=n, unique_users=len(distinct)), [key]
