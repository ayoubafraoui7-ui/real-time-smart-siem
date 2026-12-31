
from uuid import uuid5, NAMESPACE_URL

from flink.config import (
    ALERT_COOLDOWN_SECONDS,
    WINDOW_SIZE_SECONDS
)


class AlertManager:

    MESSAGES = {
        "REPEATED_FAILURES":
            "Repeated login failures detected",

        "BRUTE_FORCE":
            "Possible brute force detected",

        "CRITICAL_BRUTE_FORCE":
            "Critical login failure frequency detected",

        "PASSWORD_SPRAYING":
            "Possible password spraying detected",

        "DISTRIBUTED_ATTACK":
            "Possible distributed attack detected",

        "SUCCESS_AFTER_FAILURES":
            "Successful login after repeated failures"
    }

    def __init__(self):

        self.cooldown_ms = (
            ALERT_COOLDOWN_SECONDS * 1000
        )

        self.last_alerts = {}

    def _get_key(self, event, alert_type):

        if alert_type == "DISTRIBUTED_ATTACK":

            return (
                alert_type,
                event["username"]
            )

        if alert_type == "SUCCESS_AFTER_FAILURES":

            return (
                alert_type,
                event["source_ip"],
                event["username"],
                event["service"]
            )

        return (
            alert_type,
            event["source_ip"]
        )

    def _cleanup(self, timestamp):

        expired_keys = [
            key
            for key, last_time
            in self.last_alerts.items()
            if timestamp - last_time >= self.cooldown_ms
        ]

        for key in expired_keys:

            del self.last_alerts[key]

    def generate(self, event, detection):

        timestamp = event["event_time_ms"]

        alert_type = detection["alert_type"]

        self._cleanup(timestamp)

        key = self._get_key(event, alert_type)

        last_time = self.last_alerts.get(key)

        if (
            last_time is not None
            and timestamp - last_time < self.cooldown_ms
        ):

            return None

        self.last_alerts[key] = timestamp

        alert_id = str(
            uuid5(
                NAMESPACE_URL,
                f"{event['event_id']}:{alert_type}"
            )
        )

        alert = {
            "alert_id": alert_id,
            "event_id": event["event_id"],
            "timestamp": event["timestamp"],
            "alert_type": alert_type,
            "severity": detection["severity"],
            "source_ip": event["source_ip"],
            "username": event["username"],
            "service": event["service"],
            "failure_count": detection["failure_count"],
            "window_seconds": WINDOW_SIZE_SECONDS,
            "detection_method": "EXACT",
            "message": self.MESSAGES[alert_type]
        }

        for field in ("unique_users", "unique_ips"):

            if field in detection:

                alert[field] = detection[field]

        return alert
