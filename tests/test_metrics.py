
from flink.metrics_aggregator import MetricsAggregator


def create_event(ip="192.168.1.1", status="FAILED"):

    return {
        "source_ip": ip,
        "status": status
    }


def test_empty_metrics():

    aggregator = MetricsAggregator()

    metrics = aggregator.get_metrics()

    assert metrics["total_events"] == 0
    assert metrics["total_failed"] == 0
    assert metrics["unique_ips_exact"] == 0


def test_total_events():

    aggregator = MetricsAggregator()

    for _ in range(10):

        aggregator.update(create_event())

    metrics = aggregator.get_metrics()

    assert metrics["total_events"] == 10


def test_success_and_failure():

    aggregator = MetricsAggregator()

    aggregator.update(create_event(status="SUCCESS"))

    aggregator.update(create_event(status="FAILED"))

    metrics = aggregator.get_metrics()

    assert metrics["total_success"] == 1
    assert metrics["total_failed"] == 1


def test_failure_rate():

    aggregator = MetricsAggregator()

    for _ in range(3):

        aggregator.update(create_event())

    aggregator.update(create_event(status="SUCCESS"))

    metrics = aggregator.get_metrics()

    assert metrics["failure_rate"] == 75.0


def test_unique_ips():

    aggregator = MetricsAggregator()

    aggregator.update(create_event("192.168.1.1"))

    aggregator.update(create_event("192.168.1.2"))

    aggregator.update(create_event("192.168.1.1"))

    metrics = aggregator.get_metrics()

    assert metrics["unique_ips_exact"] == 2

    assert metrics["unique_ips_estimated"] == 2


def test_cms_frequency():

    aggregator = MetricsAggregator()

    for _ in range(5):

        aggregator.update(create_event())

    metrics = aggregator.get_metrics()

    comparison = metrics["cms_comparison"][0]

    assert comparison["exact_count"] == 5

    assert comparison["estimated_count"] == 5


def test_exact_top_k():

    aggregator = MetricsAggregator()

    for _ in range(10):

        aggregator.update(create_event("192.168.1.1"))

    for _ in range(3):

        aggregator.update(create_event("192.168.1.2"))

    metrics = aggregator.get_metrics()

    assert metrics["exact_top_k"][0]["source_ip"] == (
        "192.168.1.1"
    )

    assert metrics["exact_top_k"][0]["failure_count"] == 10


def test_top_k_overlap():

    aggregator = MetricsAggregator()

    for i in range(5):

        aggregator.update(
            create_event(f"192.168.1.{i + 1}")
        )

    metrics = aggregator.get_metrics()

    assert metrics["top_k_overlap_percent"] == 100.0


def test_success_not_counted_as_failure():

    aggregator = MetricsAggregator()

    for _ in range(10):

        aggregator.update(
            create_event(status="SUCCESS")
        )

    metrics = aggregator.get_metrics()

    assert metrics["total_failed"] == 0

    assert metrics["exact_top_k"] == []

    assert metrics["approximate_top_k"] == []


def test_sketch_memory():

    aggregator = MetricsAggregator()

    metrics = aggregator.get_metrics()

    assert metrics["cms_memory_bytes"] > 0

    assert metrics["hll_memory_bytes"] == 4096
