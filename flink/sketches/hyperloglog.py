
import math

import mmh3
import numpy as np

from flink.config import HLL_PRECISION


class HyperLogLog:

    def __init__(self, p=HLL_PRECISION):

        if not 4 <= p <= 16:
            raise ValueError(
                "Precision must be between 4 and 16"
            )

        self.p = p
        self.m = 2 ** p

        self.registers = np.zeros(
            self.m,
            dtype=np.uint8
        )

    def update(self, item):

        hash_value = mmh3.hash64(
            str(item),
            seed=0,
            signed=False
        )[0]

        index = hash_value >> (64 - self.p)

        remaining_bits = 64 - self.p

        remaining = hash_value & (
            (1 << remaining_bits) - 1
        )

        rank = (
            remaining_bits
            - remaining.bit_length()
            + 1
        )

        self.registers[index] = max(
            int(self.registers[index]),
            rank
        )

    def estimate(self):

        if self.m == 16:
            alpha = 0.673

        elif self.m == 32:
            alpha = 0.697

        elif self.m == 64:
            alpha = 0.709

        else:
            alpha = 0.7213 / (
                1 + 1.079 / self.m
            )

        harmonic_sum = sum(
            2.0 ** (-int(register))
            for register in self.registers
        )

        estimate = (
            alpha * self.m ** 2
            / harmonic_sum
        )

        # Small-range correction
        zero_registers = int(
            np.count_nonzero(
                self.registers == 0
            )
        )

        if (
            estimate <= 2.5 * self.m
            and zero_registers > 0
        ):

            estimate = self.m * math.log(
                self.m / zero_registers
            )

        return round(estimate)

    def memory_usage(self):

        return self.registers.nbytes

    def relative_error(self):

        return 1.04 / math.sqrt(self.m)

    def merge(self, other):

        if self.p != other.p:
            raise ValueError(
                "Incompatible HyperLogLog sketches"
            )

        np.maximum(self.registers, other.registers, out=self.registers)

    def reset(self):

        self.registers.fill(0)
