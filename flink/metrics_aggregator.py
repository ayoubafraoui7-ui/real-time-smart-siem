
from flink.exact_counter import ExactCounter

from flink.sketches.count_min_sketch import CountMinSketch
from flink.sketches.hyperloglog import HyperLogLog
from flink.sketches.top_k import SpaceSaving

from flink.config import TOP_K, SPACE_SAVING_CAPACITY

class MetricsAggregator:

    def __init__(self):

        self.exact = ExactCounter()
        self.cms = CountMinSketch()
        self.hll = HyperLogLog()
        self.top_k = SpaceSaving(k=SPACE_SAVING_CAPACITY)

    def update(self, event):

        ip = event["source_ip"]

        # Exact statistics
        self.exact.update(event)

        # Cardinality of all IP addresses
        self.hll.update(ip)

        # Failed connections only
        if event["status"] == "FAILED":

            self.cms.update(ip)
            self.top_k.update(ip)

    def get_metrics(self):

        stats = self.exact.get_statistics()

        exact_counts = self.exact.get_all_counts()

        exact_top = sorted(
            exact_counts.items(),
            key=lambda item: (-item[1], item[0])
        )[:TOP_K]

        exact_top_k = [
            {
                "source_ip": ip,
                "failure_count": count
            }
            for ip, count in exact_top
        ]

        approximate_top_k = self.top_k.get_top_k()[:TOP_K]

        cms_errors = []

        cms_comparison = []

        for ip, exact_count in exact_counts.items():

            estimated_count = self.cms.estimate(ip)

            error = abs(
                estimated_count - exact_count
            )

            cms_errors.append(error)

            cms_comparison.append({
                "source_ip": ip,
                "exact_count": exact_count,
                "estimated_count": estimated_count,
                "absolute_error": error
            })

        cms_mean_error = (
            sum(cms_errors) / len(cms_errors)
            if cms_errors else 0.0
        )

        exact_unique = stats["unique_ips"]

        estimated_unique = self.hll.estimate()

        hll_absolute_error = abs(
            estimated_unique - exact_unique
        )

        hll_relative_error = (
            hll_absolute_error / exact_unique * 100
            if exact_unique else 0.0
        )

        exact_ips = {
            item["source_ip"]
            for item in exact_top_k
        }

        approximate_ips = {
            item["source_ip"]
            for item in approximate_top_k
        }

        top_k_overlap = (
            len(exact_ips & approximate_ips)
            / len(exact_ips) * 100
            if exact_ips else 100.0
        )

        return {

            "total_events": stats["total_events"],

            "total_failed": stats["total_failed"],

            "total_success": stats["total_success"],

            "failure_rate": round(
                stats["failure_rate"] * 100, 2
            ),

            "unique_ips_exact": exact_unique,

            "unique_ips_estimated": estimated_unique,

            "exact_top_k": exact_top_k,

            "approximate_top_k": approximate_top_k,

            "cms_comparison": cms_comparison,

            "cms_mean_absolute_error": round(
                cms_mean_error, 4
            ),

            "cms_max_absolute_error": max(
                cms_errors, default=0
            ),

            "cms_error_bound": self.cms.error_bound(),

            "hll_absolute_error": hll_absolute_error,

            "hll_relative_error": round(
                hll_relative_error, 4
            ),

            "top_k_overlap_percent": round(
                top_k_overlap, 2
            ),

            "cms_memory_bytes": self.cms.memory_usage(),

            "hll_memory_bytes": self.hll.memory_usage(),

           "space_saving_capacity": SPACE_SAVING_CAPACITY,

            "space_saving_tracked_items": len(
              self.top_k.get_top_k()
            ),

            "output_top_k": TOP_K,
        }
