
from flink.sketches.count_min_sketch import CountMinSketch
from flink.sketches.hyperloglog import HyperLogLog
from flink.sketches.top_k import SpaceSaving

from flink.config import TOP_K, SPACE_SAVING_CAPACITY


class OptimizedAggregator:

    def __init__(self):

        self.total_events = 0
        self.total_failed = 0
        self.total_success = 0

        self.cms = CountMinSketch()
        self.hll = HyperLogLog()
        self.top_k = SpaceSaving(k=SPACE_SAVING_CAPACITY)

    def update(self, event):

        ip = event["source_ip"]

        self.total_events += 1

        self.hll.update(ip)

        if event["status"] == "FAILED":

            self.total_failed += 1

            self.cms.update(ip)
            self.top_k.update(ip)

        elif event["status"] == "SUCCESS":

            self.total_success += 1

    def get_metrics(self):

        failure_rate = (
            self.total_failed / self.total_events * 100
            if self.total_events else 0.0
        )

        approximate_top_k = []

        for item in self.top_k.get_top_k()[:TOP_K]:

            ip = item["source_ip"]

            approximate_top_k.append({

                "source_ip": ip,

                "estimated_count": item["estimated_count"],

                "error": item["error"],

                "lower_bound": item["lower_bound"],

                "cms_estimated_count": self.cms.estimate(ip)

            })

        return {

            "aggregation_mode": "OPTIMIZED",

            "total_events": self.total_events,

            "total_failed": self.total_failed,

            "total_success": self.total_success,

            "failure_rate": round(failure_rate, 2),

            "unique_ips_estimated": self.hll.estimate(),

            "approximate_top_k": approximate_top_k,

            "cms_error_bound": self.cms.error_bound(),

            "cms_memory_bytes": self.cms.memory_usage(),

            "hll_memory_bytes": self.hll.memory_usage(),

           "space_saving_capacity": SPACE_SAVING_CAPACITY,
            "space_saving_tracked_items": len(self.top_k.counters),
            "output_top_k": TOP_K,
            "hll_theoretical_error_percent": round(
                self.hll.relative_error() * 100, 4
            )

        }
