
from flink.config import TOP_K


class SpaceSaving:

    def __init__(self, k=TOP_K):

        if k < 1:
            raise ValueError(
                "Capacity must be positive"
            )

        self.k = k
        self.counters = {}

    def update(self, item):

        # Case 1: Existing item
        if item in self.counters:

            self.counters[item]["count"] += 1

            return

        # Case 2: Available capacity
        if len(self.counters) < self.k:

            self.counters[item] = {
                "count": 1,
                "error": 0
            }

            return

        # Case 3: Replace minimum counter
        minimum_item = min(
            self.counters,
            key=lambda key:
                self.counters[key]["count"]
        )

        minimum_count = (
            self.counters[minimum_item]["count"]
        )

        del self.counters[minimum_item]

        self.counters[item] = {
            "count": minimum_count + 1,
            "error": minimum_count
        }

    def estimate(self, item):

        if item not in self.counters:
            return None

        return self.counters[item]["count"]

    def get_top_k(self):

        sorted_items = sorted(
            self.counters.items(),
            key=lambda item: item[1]["count"],
            reverse=True
        )

        return [
            {
                "source_ip": ip,
                "estimated_count": values["count"],
                "error": values["error"],
                "lower_bound": (
                    values["count"]
                    - values["error"]
                )
            }
            for ip, values in sorted_items
        ]

    def reset(self):

        self.counters.clear()
