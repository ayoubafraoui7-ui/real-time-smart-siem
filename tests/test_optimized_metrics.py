
from flink.optimized_aggregator import OptimizedAggregator


def create_event(ip="192.168.1.1", status="FAILED"):

    return {
        "source_ip": ip,
        "status": status
    }


def test_empty_aggregator():

    aggregator = OptimizedAggregator()

    metrics = aggregator.get_metrics()

    assert metrics["total_events"] == 0
    assert metrics["total_failed"] == 0
    assert metrics["unique_ips_estimated"] == 0


def test_total_events():

    aggregator = OptimizedAggregator()

    for _ in range(100):

        aggregator.update(create_event())

    assert aggregator.get_metrics()["total_events"] == 100


def test_failure_rate():

    aggregator = OptimizedAggregator()

    for _ in range(3):

        aggregator.update(create_event())

    aggregator.update(
        create_event(status="SUCCESS")
    )

    assert aggregator.get_metrics()["failure_rate"] == 75.0


def test_hll_cardinality():

    aggregator = OptimizedAggregator()

    for i in range(10000):

        aggregator.update(
            create_event(f"ip-{i}", "SUCCESS")
        )

    estimated = aggregator.get_metrics()[
        "unique_ips_estimated"
    ]

    error = abs(estimated - 10000) / 10000

    assert error < 0.05


def test_cms_frequency():

    aggregator = OptimizedAggregator()

    for _ in range(100):

        aggregator.update(create_event())

    assert aggregator.cms.estimate("192.168.1.1") == 100


def test_top_k_capacity():

    aggregator = OptimizedAggregator()

    for i in range(1000):

        aggregator.update(create_event(f"ip-{i}"))

    metrics = aggregator.get_metrics()

    assert len(metrics["approximate_top_k"]) <= 10


def test_success_not_in_top_k():

    aggregator = OptimizedAggregator()

    for _ in range(100):

        aggregator.update(
            create_event(status="SUCCESS")
        )

    metrics = aggregator.get_metrics()

    assert metrics["total_failed"] == 0
    assert metrics["approximate_top_k"] == []


def test_fixed_sketch_memory():

    aggregator = OptimizedAggregator()

    cms_before = aggregator.cms.memory_usage()

    hll_before = aggregator.hll.memory_usage()

    for i in range(10000):

        aggregator.update(create_event(f"ip-{i}"))

    assert aggregator.cms.memory_usage() == cms_before

    assert aggregator.hll.memory_usage() == hll_before


def test_no_exact_counter():

    aggregator = OptimizedAggregator()

    assert not hasattr(aggregator, "exact")


def test_dominant_ip():

    aggregator = OptimizedAggregator()

    for _ in range(100):

        aggregator.update(create_event("192.168.1.1"))

    for _ in range(10):

        aggregator.update(create_event("192.168.1.2"))

    metrics = aggregator.get_metrics()

    assert metrics["approximate_top_k"][0]["source_ip"] == (
        "192.168.1.1"
    )
def test_internal_capacity():

    aggregator = OptimizedAggregator()

    assert aggregator.get_metrics()[
        "space_saving_capacity"
    ] == 50


def test_internal_capacity_limit():

    aggregator = OptimizedAggregator()

    for i in range(1000):

        aggregator.update(create_event(f"ip-{i}"))

    metrics = aggregator.get_metrics()

    assert metrics["space_saving_tracked_items"] == 50


def test_output_top_k_limit():

    aggregator = OptimizedAggregator()

    for i in range(1000):

        aggregator.update(create_event(f"ip-{i}"))

    metrics = aggregator.get_metrics()

    assert len(metrics["approximate_top_k"]) == 10

    assert metrics["output_top_k"] == 10
