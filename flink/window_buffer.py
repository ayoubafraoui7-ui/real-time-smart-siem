"""Event-time membership shared by the Flink operators and local parity tests."""
from flink.config import WINDOW_SIZE_SECONDS, WINDOW_SLIDE_SECONDS

SIZE = WINDOW_SIZE_SECONDS * 1000
STEP = WINDOW_SLIDE_SECONDS * 1000


def open_ends(timestamp, watermark):
    # Flink's event-time trigger fires at end - 1 millisecond.
    first = (timestamp // STEP + 1) * STEP
    return tuple(end for end in range(first, timestamp + SIZE + 1, STEP)
                 if end - 1 > watermark)


def split_window(records, end):
    active, keep = [], []
    for record in records:
        t = record[0]
        if end - SIZE <= t < end:
            active.append(record)
        if t >= end - SIZE + STEP:
            keep.append(record)
    return active, keep
