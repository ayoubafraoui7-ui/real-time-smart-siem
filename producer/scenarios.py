import random
import uuid
from datetime import datetime, timedelta, timezone

USERNAMES = ["admin", "ayoub", "user1", "test", "guest", "root", "operator"]
SERVICES = ["SSH", "WEB", "FTP", "VPN"]


def current_timestamp(offset_seconds=0.0):
    """Retourne un timestamp UTC au format ISO 8601 avec millisecondes."""
    ts = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def create_event(source_ip, username, status, service="SSH", event_time_offset=0.0):
    """Crée un événement JSON conforme au contrat commun."""
    produced_at = current_timestamp()
    event_ts = produced_at if event_time_offset == 0.0 else current_timestamp(event_time_offset)
    return {
        "event_id": str(uuid.uuid4()),
        "timestamp": event_ts,
        "produced_at": produced_at,
        "source_ip": source_ip,
        "username": username,
        "status": status,
        "service": service,
    }


def normal_events(count=5):
    """Connexions normales réussies."""
    return [
        create_event(
            f"192.168.1.{random.randint(10, 90)}",
            random.choice(USERNAMES),
            "SUCCESS",
            random.choice(SERVICES),
        )
        for _ in range(count)
    ]


def occasional_failure():
    """Échec occasionnel isolé."""
    return [
        create_event(
            f"192.168.1.{random.randint(10, 90)}",
            random.choice(USERNAMES),
            "FAILED",
            random.choice(SERVICES),
        )
    ]


# Scenario 1: Brute Force (échecs répétés depuis une même IP)
def brute_force(source_ip="192.168.1.100", username="admin", service="SSH", count=5):
    return [
        create_event(source_ip, username, "FAILED", service)
        for _ in range(count)
    ]


# Scenario 2: Multiple Accounts (password spraying depuis une même IP)
def multiple_accounts(source_ip="192.168.1.150", service="WEB"):
    accounts = ["admin", "user1", "guest", "test", "ayoub"]
    return [
        create_event(source_ip, account, "FAILED", service)
        for account in accounts
    ]


# Scenario 3: Multiple IPs (même compte ciblé depuis plusieurs IPs)
def multiple_ips(username="admin", service="VPN", count=5):
    numbers = random.sample(range(1, 255), count)
    return [
        create_event(f"192.168.1.{number}", username, "FAILED", service)
        for number in numbers
    ]


# Scenario 4: Success After Failures
def success_after_failures(source_ip="192.168.1.200", username="admin", service="SSH", failures=5):
    events = [
        create_event(source_ip, username, "FAILED", service, event_time_offset=-0.01)
        for _ in range(failures)
    ]
    events.append(create_event(source_ip, username, "SUCCESS", service))
    return events


# Scenario 5: Invalid Logs
def invalid_logs():
    return [
        {
            **create_event("192.168.1.50", "admin", "FAILED", "SSH"),
            "status": "UNKNOWN",
        },
        {
            "event_id": str(uuid.uuid4()),
            "timestamp": current_timestamp(),
            "produced_at": current_timestamp(),
            "source_ip": "192.168.1.60",
            "username": "guest",
            "status": "FAILED",
        },
        {
            "event_id": str(uuid.uuid4()),
            "timestamp": current_timestamp(),
            "produced_at": current_timestamp(),
            "username": "root",
            "status": "FAILED",
            "service": "SSH",
        },
        {
            **create_event("192.168.1.70", "admin", "FAILED", "FTP"),
            "timestamp": "not-a-valid-timestamp",
        },
    ]


# Scenario 6: Late Events (événements arrivant en retard)
def late_events(count=3, delay_seconds=120):
    return [
        create_event(
            f"192.168.1.{random.randint(10, 250)}",
            random.choice(USERNAMES),
            random.choice(["SUCCESS", "FAILED"]),
            random.choice(SERVICES),
            event_time_offset=-(delay_seconds + i * 15),
        )
        for i in range(count)
    ]


SCENARIOS = {
    "normal": normal_events,
    "occasional_failure": occasional_failure,
    "brute_force": brute_force,
    "multiple_accounts": multiple_accounts,
    "multiple_ips": multiple_ips,
    "success_after_failures": success_after_failures,
    "invalid_logs": invalid_logs,
    "late_events": late_events,
}


def get_all_scenario_events():
    """Retourne un lot contenant tous les scénarios de validation."""
    events = []
    for name in (
        "normal",
        "occasional_failure",
        "brute_force",
        "multiple_accounts",
        "multiple_ips",
        "success_after_failures",
        "late_events",
        "invalid_logs",
    ):
        events.extend(SCENARIOS[name]())
    return events
