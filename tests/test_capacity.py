from scripts.capacity import trends
from scripts.live_report import load_caught_up


def test_heartbeats_cannot_hide_partition_lag():
    sample = dict(end=[150, 120, 200], lag=[0, 21, 0])
    assert not load_caught_up(sample, {0:100, 1:100, 2:100})
    sample["lag"][1] = 20
    assert load_caught_up(sample, {0:100, 1:100, 2:100})


def test_capacity_excludes_warmup_and_rejects_restarts():
    samples = [dict(time=t, counts=dict(restored=0), end=[100*t], lag=[5*t],
                    vertices={k:["RUNNING", rate*t] for k, rate in
                              [("IP Detection",100), ("USER Detection",95), ("Aggregation",90)]})
               for t in range(0, 131, 5)]
    rates = trends(samples, 0, 120)
    assert rates["seconds"] == 90 and rates["committed_lag_slope_eps"] == 5
    assert min(rates["branch_input_eps"].values()) == 90
    assert not trends(samples, 0, 30)["usable"]
    samples[24]["counts"]["restored"] = 1
    assert not trends(samples, 0, 120)["usable"]
