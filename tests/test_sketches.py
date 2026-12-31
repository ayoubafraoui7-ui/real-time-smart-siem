
from flink.sketches.count_min_sketch import CountMinSketch
from flink.sketches.hyperloglog import HyperLogLog
from flink.sketches.top_k import SpaceSaving


# =========================
# Count-Min Sketch tests
# =========================

def test_cms_empty():

    cms = CountMinSketch()

    assert cms.estimate("IP-A") == 0


def test_cms_frequency():

    cms = CountMinSketch()

    for _ in range(5):
        cms.update("IP-A")

    assert cms.estimate("IP-A") == 5


def test_cms_no_underestimation():

    cms = CountMinSketch()

    for i in range(1000):
        cms.update(f"IP-{i}")

    assert cms.estimate("IP-100") >= 1


def test_cms_merge():

    cms1 = CountMinSketch()
    cms2 = CountMinSketch()

    cms1.update("IP-A", 3)
    cms2.update("IP-A", 2)

    cms1.merge(cms2)

    assert cms1.estimate("IP-A") == 5


def test_cms_reset():

    cms = CountMinSketch()

    cms.update("IP-A")

    cms.reset()

    assert cms.estimate("IP-A") == 0


# =========================
# HyperLogLog tests
# =========================

def test_hll_empty():

    hll = HyperLogLog()

    assert hll.estimate() == 0


def test_hll_duplicates():

    hll = HyperLogLog()

    for _ in range(100):
        hll.update("IP-A")

    assert hll.estimate() == 1


def test_hll_cardinality():

    hll = HyperLogLog()

    for i in range(10000):
        hll.update(f"IP-{i}")

    estimate = hll.estimate()

    relative_error = (
        abs(estimate - 10000) / 10000
    )

    assert relative_error < 0.05


def test_hll_merge():

    hll1 = HyperLogLog()
    hll2 = HyperLogLog()

    hll1.update("IP-A")
    hll1.update("IP-B")

    hll2.update("IP-B")
    hll2.update("IP-C")

    hll1.merge(hll2)

    assert hll1.estimate() == 3


def test_hll_reset():

    hll = HyperLogLog()

    hll.update("IP-A")

    hll.reset()

    assert hll.estimate() == 0


# =========================
# Space-Saving tests
# =========================

def test_top_k_frequency():

    top = SpaceSaving(k=3)

    for _ in range(10):
        top.update("IP-A")

    top.update("IP-B")

    result = top.get_top_k()

    assert result[0]["source_ip"] == "IP-A"

    assert result[0]["estimated_count"] == 10


def test_top_k_capacity():

    top = SpaceSaving(k=3)

    for i in range(100):
        top.update(f"IP-{i}")

    assert len(top.counters) == 3


def test_top_k_replacement():

    top = SpaceSaving(k=2)

    top.update("IP-A")
    top.update("IP-A")
    top.update("IP-B")
    top.update("IP-C")

    assert "IP-C" in top.counters

    assert top.counters["IP-C"]["count"] == 2

    assert top.counters["IP-C"]["error"] == 1


def test_top_k_reset():

    top = SpaceSaving()

    top.update("IP-A")

    top.reset()

    assert len(top.counters) == 0
