"""Minute-bucket time helpers.

Every counter in this service is keyed by an integer **epoch minute**::

    epoch_minute = int(unix_seconds // 60)

The HTTP API accepts that integer directly.  It also accepts ISO-8601 strings
(``2026-12-04T06:05:00Z`` or ``2026-12-04T06:05``); naive timestamps are
interpreted as UTC.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Union

#: The queried window covers the current minute plus the previous four: 5 buckets.
WINDOW_BUCKETS = 5

#: Number of completed minutes looked back from the current minute.
LOOKBACK_MINUTES = WINDOW_BUCKETS - 1  # 4

MinuteValue = Union[int, str]


def current_minute() -> int:
    """Return the current epoch minute using the wall clock."""
    import time

    return int(time.time() // 60)


def parse_minute(value: MinuteValue) -> int:
    """Normalize an API ``minute`` value to an integer epoch minute.

    Raises ``ValueError`` for anything that cannot be interpreted.
    """
    if isinstance(value, bool):  # pragma: no cover - defensive
        raise ValueError("minute must be an integer epoch-minute or an ISO-8601 string")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("minute must not be empty")
        # A bare integer string is treated as an epoch minute.
        try:
            return int(text)
        except ValueError:
            pass
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(
                f"minute {value!r} is not an epoch-minute integer or ISO-8601 timestamp"
            ) from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return int(parsed.timestamp() // 60)
    raise ValueError(f"unsupported minute type: {type(value).__name__}")


def window_bounds(current: int, lookback: int = LOOKBACK_MINUTES) -> tuple[int, int]:
    """Return ``(oldest_minute, newest_minute)`` for a window ending at ``current``."""
    return current - lookback, current


def minute_range(low: int, high: int) -> list[int]:
    """All minute buckets from ``low`` through ``high`` inclusive."""
    return list(range(low, high + 1))
