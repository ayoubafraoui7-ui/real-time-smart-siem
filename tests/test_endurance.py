from scripts.endurance import evaluate_stage


def test_endurance_detects_late_saturation_and_telemetry_loss():
    samples = [dict(time=t, counts=dict(restored=0), end=[100*t], lag=[0],
                    vertices={k:["RUNNING",100*t] for k in
                              ("IP Detection", "USER Detection", "Aggregation")})
               for t in range(0, 301, 5)]
    row = dict(passed=True, windows=30, alerts=9)
    stage = dict(start=0, end=300, rate=100)
    assert evaluate_stage(row, stage, samples)["endurance_passed"]
    assert not evaluate_stage(row, stage, samples[5:])["endurance_passed"]
    assert not evaluate_stage(row, dict(stage,end=240), samples)["endurance_passed"]
    for s in samples:
        s["lag"] = [max(0, s["time"]-150)*6]
    assert not evaluate_stage(row, stage, samples)["endurance_passed"]
