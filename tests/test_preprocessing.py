
import json

from flink.preprocessing import validate_log


def create_valid_log():

    return {
        "event_id": "00000000-0000-4000-8000-000000000001",
        "timestamp": "2026-12-26T10:00:01.000Z",
        "produced_at": "2026-12-26T10:00:01.100Z",
        "source_ip": "192.168.1.25",
        "username": "admin",
        "status": "FAILED",
        "service": "SSH"
    }


def test_valid_log():

    event, error = validate_log(
        json.dumps(create_valid_log())
    )

    assert error is None
    assert event is not None


def test_invalid_json():

    event, error = validate_log("invalid json")

    assert event is None
    assert error is not None


def test_invalid_ip():

    log = create_valid_log()
    log["source_ip"] = "999.999.999.999"

    event, error = validate_log(json.dumps(log))

    assert event is None
    assert error is not None


def test_missing_field():

    log = create_valid_log()
    del log["source_ip"]

    event, error = validate_log(json.dumps(log))

    assert event is None
    assert error is not None


def test_status_normalization():

    log = create_valid_log()
    log["status"] = "failed"

    event, error = validate_log(json.dumps(log))

    assert error is None
    assert event["status"] == "FAILED"


def test_invalid_timestamp():

    log = create_valid_log()
    log["timestamp"] = "invalid date"

    event, error = validate_log(json.dumps(log))

    assert event is None
    assert error is not None
