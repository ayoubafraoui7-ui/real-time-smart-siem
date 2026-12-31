from flink.detectors.early import advance


def event(i, ms=100001):
    return dict(status="FAILED", source_ip="192.0.2.10", event_id=str(i),
                timestamp="2026-01-01T00:00:00Z", produced_at="2026-01-01T00:00:00Z",
                event_time_ms=ms)


def test_thresholds_cooldown_and_replay():
    state = None
    found = []
    for i in range(25):
        replay = advance(state, event(i), 95000)
        state, alerts = advance(state, event(i), 95000)
        assert [a["prealert_id"] for a in alerts] == [a["prealert_id"] for a in replay[1]]
        found.extend(alerts)
    assert [a["failure_count"] for a in found] == [3,5,20]
    assert {a["window_end_ms"] for a in found} == {110000}
    assert not advance(state, event(30, 110001), 105000)[1]
    for i in range(3):
        state, alerts = advance(state, event(40+i, 160002), 155000)
    assert alerts[0]["threshold"] == 3 and alerts[0]["window_end_ms"] == 170000


def test_success_expired_and_out_of_order():
    assert advance(None, dict(event(0),status="SUCCESS"), 0) == (None,[])
    assert advance(None, event(1), 159999) == (None,[])
    state, _ = advance(None, event(2,121000), 113000)
    state, _ = advance(state, event(3,122000), 113000)
    _, alerts = advance(state, event(4), 113000)
    assert alerts[0]["window_end_ms"] == 130000
    assert alerts[0]["phase"] == "PROVISIONAL"


def test_half_open_boundaries():
    state, _ = advance(None, event(0,100000), 0)
    state, _ = advance(state, event(1,100001), 0)
    assert not advance(state,event(2,160000),0)[1]
