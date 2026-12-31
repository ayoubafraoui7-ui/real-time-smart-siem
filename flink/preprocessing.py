
import json
import ipaddress

from datetime import datetime, timezone
from uuid import UUID

from flink.config import (
    VALID_STATUSES,
    VALID_SERVICES
)


REQUIRED_FIELDS = {
    "event_id",
    "timestamp",
    "produced_at",
    "source_ip",
    "username",
    "status",
    "service"
}


def parse_timestamp(value):

    if not isinstance(value, str):
        raise ValueError("Timestamp must be a string")

    parsed = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if parsed.tzinfo is None:
        raise ValueError("Timestamp must contain a timezone")

    return parsed.astimezone(timezone.utc)


def validate_log(raw_log):

    try:
        event = json.loads(raw_log)

        if not isinstance(event, dict):
            return None, "Expected a JSON object"

        # 1. Check required fields
        missing = REQUIRED_FIELDS - event.keys()

        if missing:
            return None, f"Missing fields: {missing}"

        # 2. Validate field types
        for field in REQUIRED_FIELDS:
            if not isinstance(event[field], str):
                return None, f"Invalid type: {field}"

        # 3. Validate event ID
        UUID(event["event_id"])

        # 4. Validate and normalize IP
        event["source_ip"] = str(
            ipaddress.ip_address(event["source_ip"])
        )

        # 5. Normalize status and service
        event["status"] = event["status"].strip().upper()
        event["service"] = event["service"].strip().upper()

        if event["status"] not in VALID_STATUSES:
            return None, "Invalid status"

        if event["service"] not in VALID_SERVICES:
            return None, "Invalid service"

        # 6. Validate username
        event["username"] = event["username"].strip()

        if not event["username"]:
            return None, "Empty username"

        # 7. Validate timestamps
        event_time = parse_timestamp(event["timestamp"])

        produced_time = parse_timestamp(
            event["produced_at"]
        )

        # 8. Normalize timestamps to UTC
        event["timestamp"] = event_time.isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")

        event["produced_at"] = produced_time.isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")

        # 9. Add timestamp in milliseconds for Flink
        event["event_time_ms"] = int(
            event_time.timestamp() * 1000
        )

        return event, None

    except json.JSONDecodeError:
        return None, "Invalid JSON"

    except (ValueError, TypeError, OverflowError) as error:
        return None, str(error)
