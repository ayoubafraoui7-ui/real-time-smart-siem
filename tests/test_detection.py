
from uuid import uuid4

from flink.windows import SlidingWindow
from flink.detectors.detection_rules import DetectionRules
from flink.detectors.alert_manager import AlertManager


def create_event(
    second,
    ip="192.168.1.25",
    username="admin",
    status="FAILED",
    service="SSH"
):

    return {
        "event_id": str(uuid4()),
        "timestamp": "2026-12-26T10:00:00.000Z",
        "event_time_ms": second * 1000,
        "source_ip": ip,
        "username": username,
        "status": status,
        "service": service
    }


def get_types(alerts):

    return {
        alert["alert_type"]
        for alert in alerts
    }


def test_normal_activity():

    window = SlidingWindow()
    detector = DetectionRules()

    event = create_event(1)

    window.add(event)

    assert detector.evaluate(event, window) == []


def test_repeated_failures():

    window = SlidingWindow()
    detector = DetectionRules()

    for i in range(3):

        event = create_event(i)

        window.add(event)

    alerts = detector.evaluate(event, window)

    assert "REPEATED_FAILURES" in get_types(alerts)


def test_brute_force():

    window = SlidingWindow()
    detector = DetectionRules()

    for i in range(5):

        event = create_event(i)

        window.add(event)

    alerts = detector.evaluate(event, window)

    assert "BRUTE_FORCE" in get_types(alerts)

    assert "REPEATED_FAILURES" not in get_types(alerts)


def test_critical_brute_force():

    window = SlidingWindow()
    detector = DetectionRules()

    for i in range(20):

        event = create_event(i)

        window.add(event)

    alerts = detector.evaluate(event, window)

    assert "CRITICAL_BRUTE_FORCE" in get_types(alerts)


def test_password_spraying():

    window = SlidingWindow()
    detector = DetectionRules()

    for i in range(5):

        event = create_event(
            i,
            username=f"user{i}"
        )

        window.add(event)

    alerts = detector.evaluate(event, window)

    assert "PASSWORD_SPRAYING" in get_types(alerts)


def test_distributed_attack():

    window = SlidingWindow()
    detector = DetectionRules()

    for i in range(5):

        event = create_event(
            i,
            ip=f"192.168.1.{i + 1}"
        )

        window.add(event)

    alerts = detector.evaluate(event, window)

    assert "DISTRIBUTED_ATTACK" in get_types(alerts)


def test_success_after_failures():

    window = SlidingWindow()
    detector = DetectionRules()

    for i in range(5):

        window.add(create_event(i))

    success = create_event(
        6,
        status="SUCCESS"
    )

    window.add(success)

    alerts = detector.evaluate(success, window)

    assert "SUCCESS_AFTER_FAILURES" in get_types(alerts)


def test_success_different_user():

    window = SlidingWindow()
    detector = DetectionRules()

    for i in range(5):

        window.add(create_event(i))

    success = create_event(
        6,
        username="other_user",
        status="SUCCESS"
    )

    window.add(success)

    alerts = detector.evaluate(success, window)

    assert "SUCCESS_AFTER_FAILURES" not in get_types(alerts)


def test_window_expiration():

    window = SlidingWindow(size_seconds=60)

    window.add(create_event(0))

    window.add(create_event(30))

    window.add(create_event(61))

    assert len(window.get_events()) == 2


def test_expired_failures():

    window = SlidingWindow()
    detector = DetectionRules()

    for i in range(5):

        window.add(create_event(i))

    event = create_event(100)

    window.add(event)

    assert detector.evaluate(event, window) == []


def test_alert_deduplication():

    manager = AlertManager()

    detection = {
        "alert_type": "BRUTE_FORCE",
        "severity": "HIGH",
        "failure_count": 5
    }

    first = manager.generate(
        create_event(5),
        detection
    )

    second = manager.generate(
        create_event(6),
        detection
    )

    assert first is not None

    assert second is None


def test_alert_after_cooldown():

    manager = AlertManager()

    detection = {
        "alert_type": "BRUTE_FORCE",
        "severity": "HIGH",
        "failure_count": 5
    }

    first = manager.generate(
        create_event(5),
        detection
    )

    second = manager.generate(
        create_event(66),
        detection
    )

    assert first is not None

    assert second is not None


def test_severity_escalation():

    manager = AlertManager()

    medium = manager.generate(
        create_event(3),
        {
            "alert_type": "REPEATED_FAILURES",
            "severity": "MEDIUM",
            "failure_count": 3
        }
    )

    high = manager.generate(
        create_event(5),
        {
            "alert_type": "BRUTE_FORCE",
            "severity": "HIGH",
            "failure_count": 5
        }
    )

    assert medium is not None

    assert high is not None
