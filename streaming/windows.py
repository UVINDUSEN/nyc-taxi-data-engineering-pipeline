"""Pure event-time sliding-window calculations (easy to unit test).

Each accepted event updates five overlapping [start,end) windows, window length
five minutes and slide one minute. The producer emits current-time simulated events
while keeping original source pickup time as a separate field.
"""
from __future__ import annotations

from datetime import datetime, timedelta


def window_starts(
    event_time: datetime, window_minutes: int = 5, slide_minutes: int = 1
) -> list[datetime]:
    if event_time.tzinfo is None:
        raise ValueError("event_time must be timezone-aware")
    if window_minutes < 1 or slide_minutes < 1 or window_minutes % slide_minutes:
        raise ValueError("window_minutes must be a multiple of slide_minutes")
    anchor = event_time.replace(second=0, microsecond=0)
    anchor = anchor.replace(minute=(anchor.minute // slide_minutes) * slide_minutes)
    starts = [anchor - timedelta(minutes=slide_minutes * i)
              for i in range(window_minutes // slide_minutes)]
    return starts


def is_late(event_time: datetime, max_event_time: datetime, allowed_seconds: int = 120) -> bool:
    if allowed_seconds < 0:
        raise ValueError("allowed_seconds cannot be negative")
    if event_time.tzinfo is None or max_event_time.tzinfo is None:
        raise ValueError("event time and watermark must be timezone-aware")
    return event_time < max_event_time - timedelta(seconds=allowed_seconds)
