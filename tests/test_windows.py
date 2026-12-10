from datetime import datetime, timedelta, timezone

import pytest

from streaming.windows import is_late, window_starts


def test_five_minute_sliding_window_starts():
    event = datetime(2026, 11, 6, 9, 7, 35, tzinfo=timezone.utc)
    starts = window_starts(event)
    assert len(starts) == 5
    assert starts[0] == datetime(2026, 11, 6, 9, 7, tzinfo=timezone.utc)
    assert starts[-1] == datetime(2026, 11, 6, 9, 3, tzinfo=timezone.utc)
    assert all(start <= event < start + timedelta(minutes=5) for start in starts)


def test_sliding_window_cross_hour_rollover():
    event = datetime(2026, 11, 6, 0, 1, 10, tzinfo=timezone.utc)
    starts = window_starts(event)
    assert starts[-1].date().isoformat() == "2026-11-05"
    assert starts[-1].hour == 23
    assert starts[-1].minute == 57


def test_late_event_threshold_is_strict():
    latest = datetime(2026, 11, 6, 9, 10, tzinfo=timezone.utc)
    assert not is_late(latest - timedelta(seconds=120), latest)
    assert is_late(latest - timedelta(seconds=121), latest)
    assert not is_late(latest + timedelta(seconds=5), latest)


def test_unsafe_naive_event_rejected():
    with pytest.raises(ValueError, match="timezone"):
        window_starts(datetime(2026, 11, 6, 10, 15))


def test_custom_sliding_granularity():
    event = datetime(2026, 11, 6, 10, 11, 58, tzinfo=timezone.utc)
    starts = window_starts(event, window_minutes=10, slide_minutes=2)
    assert len(starts) == 5
    assert starts[0].minute == 10
    assert starts[-1].minute == 2
