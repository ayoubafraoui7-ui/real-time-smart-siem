
import math

import mmh3
import numpy as np

from flink.config import CMS_EPSILON, CMS_DELTA


class CountMinSketch:

    def __init__(
        self,
        epsilon=CMS_EPSILON,
        delta=CMS_DELTA
    ):

        if not 0 < epsilon < 1:
            raise ValueError("Invalid epsilon")

        if not 0 < delta < 1:
            raise ValueError("Invalid delta")

        self.epsilon = epsilon
        self.delta = delta

        self.width = math.ceil(
            math.e / epsilon
        )

        self.depth = math.ceil(
            math.log(1 / delta)
        )

        self.table = np.zeros(
            (self.depth, self.width),
            dtype=np.uint64
        )

        self.total_count = 0

    def _hash(self, item, seed):

        return mmh3.hash(
            str(item),
            seed=seed,
            signed=False
        ) % self.width

    def update(self, item, count=1):

        if not isinstance(count, int) or count < 1:
            raise ValueError(
                "Count must be a positive integer"
            )

        for row in range(self.depth):

            column = self._hash(item, row)

            self.table[row, column] += count

        self.total_count += count

    def estimate(self, item):

        estimates = []

        for row in range(self.depth):

            column = self._hash(item, row)

            estimates.append(
                int(self.table[row, column])
            )

        return min(estimates)

    def memory_usage(self):

        return self.table.nbytes

    def error_bound(self):

        return self.epsilon * self.total_count

    def merge(self, other):

        if (
            self.width != other.width
            or self.depth != other.depth
            or self.epsilon != other.epsilon
            or self.delta != other.delta
        ):

            raise ValueError(
                "Incompatible sketches"
            )

        self.table += other.table

        self.total_count += other.total_count

    def reset(self):

        self.table.fill(0)

        self.total_count = 0
