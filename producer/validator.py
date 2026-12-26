import ipaddress
import re
import uuid
from datetime import datetime

REQUIRED_FIELDS = (
    "event_id", "timestamp", "produced_at",
    "source_ip", "username", "status", "service",
)
VALID_STATUSES = {"SUCCESS", "FAILED"}
VALID_SERVICES = {"SSH", "WEB", "FTP", "VPN"}

# Exemple : 2026-12-25T21:30:05.123Z
TIMESTAMP_PATTERN = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z")


def is_valid_timestamp(value):
    if not TIMESTAMP_PATTERN.fullmatch(value):
        return False
    try:
        datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ")
    except ValueError:  # ex : mois 13
        return False
    return True


def validate_event(event):
    """Retourne (True, []) si l'événement est valide, sinon (False, erreurs)."""
    if not isinstance(event, dict):
        return False, ["event must be a JSON object"]

    errors = []
    for field in REQUIRED_FIELDS:
        value = event.get(field)
        if field not in event:
            errors.append(f"missing field: {field}")
        elif not isinstance(value, str) or not value.strip():
            errors.append(f"{field} must be a non-empty string")

    # Les contrôles suivants supposent que tous les champs sont des textes
    if errors:
        return False, errors

    try:
        uuid.UUID(event["event_id"])
    except ValueError:
        errors.append("event_id is not a valid UUID")

    for field in ("timestamp", "produced_at"):
        if not is_valid_timestamp(event[field]):
            errors.append(f"{field} is not a valid UTC timestamp")

    try:
        ipaddress.ip_address(event["source_ip"])
    except ValueError:
        errors.append("source_ip is not a valid IP address")

    if event["status"] not in VALID_STATUSES:
        errors.append(f"invalid status: {event['status']}")

    if event["service"] not in VALID_SERVICES:
        errors.append(f"invalid service: {event['service']}")

    return not errors, errors


if __name__ == "__main__":
    from log_generator import generate_event
    from scenarios import invalid_logs

    for event in [generate_event(), *invalid_logs()]:
        print(validate_event(event))