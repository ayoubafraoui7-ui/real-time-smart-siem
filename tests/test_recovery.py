"""Integration checks on the immutable recovery export and the local audit format."""
from collections import Counter

from scripts.live_report import rows
from scripts.validate_recovery import R, expected, lines, read
from flink.preprocessing import validate_log
import json


import pytest

@pytest.mark.skipif(not (R / "live_benchmark_100_9a8247ee.json").exists(), reason="Local historical capture only")
def test_archived_replays():
    b = read(R / "live_benchmark_100_9a8247ee.json")
    ids = set(b["attack_event_ids"])
    attacks = [validate_log(s)[0] for s in lines("input") if json.loads(s).get("event_id") in ids]
    assert len(attacks) == len(ids) == 600
    alerts = [a for a in map(json.loads, lines("alerts")) if a["event_id"] in ids]
    assert len(alerts) == 9
    assert set(expected(attacks)) == {a["alert_id"] for a in alerts}
    assert sorted(Counter(a["alert_id"] for a in alerts).values()) == [1,1,1,2,2,2]


def test_audit_batches(tmp_path):
    path = tmp_path / "worker.jsonl"
    path.write_text('[10000, ["a"]][10000, ["b"]]\n\n')
    assert list(rows(path)) == [[10000, ["a"]], [10000, ["b"]]]
