
from collections import deque

from flink.config import WINDOW_SIZE_SECONDS


class SlidingWindow:

    def __init__(self, size_seconds=WINDOW_SIZE_SECONDS):

        self.size_ms = size_seconds * 1000

        self.events = deque()

        self.last_timestamp = None

    def add(self, event):

        timestamp = event["event_time_ms"]

        if (
            self.last_timestamp is not None
            and timestamp < self.last_timestamp
        ):
            raise ValueError(
                "Local window requires ordered events"
            )

        self.last_timestamp = timestamp

        self.events.append(event)

        self.expire(timestamp)

    def expire(self, current_timestamp):

        limit = current_timestamp - self.size_ms

        while (
            self.events
            and self.events[0]["event_time_ms"] <= limit
        ):

            self.events.popleft()

    def get_events(self):

        return list(self.events)

    def get_failed_events(self):

        return [
            event
            for event in self.events
            if event["status"] == "FAILED"
        ]

    def get_failed_by_ip(self, ip):

        return [
            event
            for event in self.events
            if event["source_ip"] == ip
            and event["status"] == "FAILED"
        ]

    def get_failed_by_username(self, username):

        return [
            event
            for event in self.events
            if event["username"] == username
            and event["status"] == "FAILED"
        ]

    def reset(self):

        self.events.clear()

        self.last_timestamp = None
