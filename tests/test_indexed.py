import random
import pytest
from benchmarks.compare_detection import candidates, reference, sample
from flink.detectors.indexed import detect, bucket
from scripts.validate_recovery import expected, latency
from flink.windows import SlidingWindow


@pytest.mark.parametrize("seed", range(12))
def test_parity(seed):
    events = sample(700, seed % 2, seed)
    events += events[:30]
    random.Random(seed).shuffle(events)
    assert candidates(detect, events) == candidates(reference, events)


@pytest.mark.parametrize("n", [2, 3, 4, 5, 19, 20, 21])
def test_hot_key(n):
    events = sample(n + 1, True)
    for i, e in enumerate(events):
        e.update(source_ip="a", username="u", service="SSH", status="FAILED", event_time_ms=i)
    events[-1]["status"] = "SUCCESS"
    assert candidates(detect, events) == candidates(reference, events)
    assert len(expected(events[:-1])) == sum(n >= k for k in [3, 5, 20])


def test_slow_and_late():
    window = SlidingWindow()
    for t in [0, 30000, 60000]:
        window.add(dict(event_time_ms=t, status="FAILED", source_ip="a"))
    assert len(window.get_failed_by_ip("a")) == 2
    with pytest.raises(ValueError):
        window.add(dict(event_time_ms=1000))


def test_shard_collision():
    events = sample(5000, False)
    assert len({bucket(e["source_ip"], 1) for e in events}) == 1
    assert candidates(detect, events) == candidates(reference, events)
    assert latency([4])["p99"] == 4
