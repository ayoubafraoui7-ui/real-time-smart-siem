"""Check the producer fixtures against the exact Flink contract without Docker."""
import json

from producer import scenarios
from flink.preprocessing import validate_log
from flink.detectors.indexed import detect


def test_shared_validation_and_rules():
    events = scenarios.get_all_scenario_events()
    parsed = [validate_log(json.dumps(e)) for e in events]
    assert len(events) == 34
    assert sum(bool(error) for _,error in parsed) == 4
    assert len({e["event_id"] for e in events}) == len(events)
    valid = [e for e,error in parsed if not error]
    alerts = {rule["alert_type"] for branch in ("IP", "USER")
              for _,rule,_ in detect(valid,branch)}
    assert {"BRUTE_FORCE", "PASSWORD_SPRAYING", "DISTRIBUTED_ATTACK",
            "SUCCESS_AFTER_FAILURES", "REPEATED_FAILURES"} <= alerts
