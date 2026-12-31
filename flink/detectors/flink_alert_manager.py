
import json

from datetime import datetime, timezone
from uuid import uuid5, NAMESPACE_URL

from pyflink.common import Types
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor

from flink.config import (
    ALERT_COOLDOWN_SECONDS,
    WINDOW_SIZE_SECONDS
)

from flink.detectors.alert_manager import AlertManager


class FlinkAlertManager(KeyedProcessFunction):

    def open(self, runtime_context):

        descriptor = ValueStateDescriptor(
            "last-alert-window-end",
            Types.LONG()
        )

        self.last_alert = runtime_context.get_state(
            descriptor
        )

        self.cooldown_ms = ALERT_COOLDOWN_SECONDS * 1000

    def process_element(self, value, ctx):

        candidate = json.loads(value)

        event = candidate["event"]
        detection = candidate["detection"]

        window_end = candidate["window_end_ms"]

        last_alert = self.last_alert.value()

        if last_alert is not None:

            if window_end - last_alert < self.cooldown_ms:
                return

        self.last_alert.update(window_end)

        ctx.timer_service().register_event_time_timer(
            window_end + self.cooldown_ms
        )

        alert_type = detection["alert_type"]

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
            "detected_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "alert_type": alert_type,
            "severity": detection["severity"],
            "source_ip": event["source_ip"],
            "username": event["username"],
            "service": event["service"],
            "failure_count": detection["failure_count"],
            "window_seconds": WINDOW_SIZE_SECONDS,
            "window_start_ms": candidate["window_start_ms"],
            "window_end_ms": window_end,
            "detection_method": "EXACT",
            "message": AlertManager.MESSAGES.get(
                alert_type,
                alert_type
            )
        }

        for field in ["unique_users", "unique_ips"]:

            if field in detection:
                alert[field] = detection[field]

        yield json.dumps(alert)

    def on_timer(self, timestamp, ctx):
        last_alert = self.last_alert.value()

        if last_alert is not None:
            if timestamp >= last_alert + self.cooldown_ms:
                self.last_alert.clear()

        return []
