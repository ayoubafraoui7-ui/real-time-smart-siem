
import json
import time

from log_generator import generate_event
from scenarios import (
    brute_force,
    multiple_accounts,
    multiple_ips,
    success_after_failures,
    invalid_logs
)


def run_demo():

    events = []

    # 1. Normal events
    for i in range(5):
        events.append(generate_event())

    # 2. Brute Force
    events.extend(brute_force())

    # 3. Multiple Accounts
    events.extend(multiple_accounts())

    # 4. Multiple IPs
    events.extend(multiple_ips())

    # 5. Success After Failures
    events.extend(success_after_failures())

    # 6. Invalid Logs
    events.extend(invalid_logs())

    print(f"\nTotal events generated: {len(events)}")

    for event in events:
        print(json.dumps(event, indent=4))
        time.sleep(0.2)


if __name__ == "__main__":
    run_demo()
