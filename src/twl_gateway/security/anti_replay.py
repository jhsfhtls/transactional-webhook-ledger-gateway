"""Deterministic anti-replay timestamp validator for signed webhooks."""

from __future__ import annotations

import time
from collections.abc import Callable

from twl_gateway.security.errors import ExpiredTimestampError


class AntiReplayWindow:
    """Validates webhook UNIX timestamps within a symmetric tolerance window."""

    def __init__(
        self,
        tolerance_seconds: int = 300,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if tolerance_seconds < 0:
            raise ValueError("tolerance_seconds must be non-negative")
        self._tolerance_seconds = tolerance_seconds
        self._clock: Callable[[], float] = clock if clock is not None else time.time

    @property
    def tolerance_seconds(self) -> int:
        """Return configured anti-replay tolerance in seconds."""
        return self._tolerance_seconds

    def validate(self, timestamp: int) -> int:
        """Validate that timestamp is within [-tolerance, +tolerance] of current UTC epoch."""
        now = self._clock()
        delta = now - float(timestamp)
        if delta > self._tolerance_seconds:
            raise ExpiredTimestampError(
                f"Webhook timestamp expired ({int(delta)}s old, max {self._tolerance_seconds}s)"
            )
        if delta < -self._tolerance_seconds:
            raise ExpiredTimestampError(
                f"Webhook timestamp too far in future "
                f"({int(-delta)}s ahead, max {self._tolerance_seconds}s)"
            )
        return timestamp
