from collections import Counter
from uuid import NAMESPACE_URL, uuid5

import pytest

from benchmarks.concurrent_demo import batch, SIZES
from flink.preprocessing import validate_log
from flink.detectors.indexed import detect
from scripts.check_bursts import oracle
import json


@pytest.mark.parametrize("size", SIZES)
def test_concurrent_inputs(size):
    events = batch("unit", 1, size, "2026-12-27T10:00:00.123+00:00")
    assert len({e["event_id"] for e in events}) == size
    assert Counter(e["status"] for e in events)["FAILED"] == 35
    distributed = {i % 3 for i,e in enumerate(events) if e["username"].endswith("_distributed")}
    assert distributed == {0,1,2}
    valid = []
    for event in reversed(events):
        e, error = validate_log(json.dumps(dict(event, produced_at=event["timestamp"])))
        assert error is None
        valid.append(e)
    actual = {}
    for branch in ["IP","USER"]:
        for event, detection, scope in detect(valid, branch):
            kind = detection["alert_type"]
            key = str(uuid5(NAMESPACE_URL, f"{event['event_id']}:{kind}"))
            actual[key] = [kind, detection["failure_count"]]
    assert len(actual) == 10
    assert actual == oracle(events)
