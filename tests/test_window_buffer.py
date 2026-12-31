import random
from collections import defaultdict
from flink.window_buffer import split_window, open_ends


def test_partial_lateness_and_exact_boundaries():
    assert open_ends(10000, 29999) == (40000,50000,60000,70000)
    assert open_ends(9999, 59999) == ()
    assert open_ends(0, 9998)[0] == 10000


def test_buffer_matches_independent_window_assignment():
    rng = random.Random(42)
    pending = []
    expected = defaultdict(list)
    for watermark in range(0,300000,10000):
        for _ in range(80):
            record = (rng.randrange(watermark-75000,watermark+45000),rng.randrange(10))
            ends = open_ends(record[0], watermark)
            if ends:
                pending.append(record)
            for end in range(watermark+10000,watermark+120000,10000):
                if end-60000 <= record[0] < end:
                    expected[end].append(record)
        active,pending = split_window(pending,watermark+10000)
        assert active == expected.pop(watermark+10000,[])
    for end in sorted(expected):
        active,pending = split_window(pending,end)
        assert active == expected[end]
    assert pending == []
