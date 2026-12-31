
from collections import defaultdict


class ExactCounter:

    def __init__(self):

        self.failed_counts = defaultdict(int)

        self.total_events = 0
        self.total_failed = 0
        self.total_success = 0

        self.unique_ips = set()

    def update(self, event):

        ip = event["source_ip"]
        status = event["status"]

        self.total_events += 1
        self.unique_ips.add(ip)

        if status == "FAILED":

            self.failed_counts[ip] += 1
            self.total_failed += 1

        elif status == "SUCCESS":

            self.total_success += 1

    def estimate(self, ip):

        return self.failed_counts.get(ip, 0)

    def get_all_counts(self):

        return dict(self.failed_counts)

    def get_top_k(self, k=10):

        return sorted(
            self.failed_counts.items(),
            key=lambda item: item[1],
            reverse=True
        )[:k]

    def get_statistics(self):

        failure_rate = (
            self.total_failed / self.total_events
            if self.total_events > 0
            else 0
        )

        return {
            "total_events": self.total_events,
            "total_failed": self.total_failed,
            "total_success": self.total_success,
            "unique_ips": len(self.unique_ips),
            "failure_rate": failure_rate
        }

    def reset(self):

        self.failed_counts.clear()
        self.unique_ips.clear()

        self.total_events = 0
        self.total_failed = 0
        self.total_success = 0
