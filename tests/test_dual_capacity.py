from scripts.dual_capacity import expected_early, input_rate
from benchmarks.lag_guard import lag_safe


def test_confirm_lag_requires_two_distinct_recent_samples_and_hard_limit():
    samples = [dict(time=0,lag=[200]),dict(time=3,lag=[230])]
    assert not lag_safe(samples,10)
    assert lag_safe(samples,10,True)
    assert not lag_safe(samples+[dict(time=6,lag=[221])],10,True)
    assert not lag_safe([samples[0],dict(time=3,lag=[300])],10,True)
    assert not lag_safe([samples[0],dict(time=7,lag=[230])],10,True)


def test_oracle_boundary_and_cooldown():
    found = expected_early([(100000+i, str(i)) for i in range(21)] +
                           [(110000,"late"),(160000,"a"),(160001,"b")])
    assert sum(found.values()) == 4
    assert found["2","REPEATED_FAILURES",110000,3] == 1
    assert found["4","BRUTE_FORCE",110000,5] == 1
    assert found["19","CRITICAL_BRUTE_FORCE",110000,20] == 1
    assert found["b","REPEATED_FAILURES",170000,3] == 1


def test_filter_and_failure_rates_use_separate_denominators():
    data = [dict(time=t, vertices={"all":["RUNNING",100*t],
                                 "failed":["RUNNING",15*t]}) for t in range(0,121,3)]
    assert input_rate(data,0,120,"all") == 100
    assert input_rate(data,0,120,"failed") == 15
    assert input_rate(data,0,30,"all") is None
