"""Fixed UTC OHLCV intervals (RD.1.C.3), without calendar semantics."""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Final

from ingestion.sessions import NS_PER_DAY, NS_PER_SECOND

_SECONDS_PER_DAY: Final[int] = NS_PER_DAY // NS_PER_SECOND
_UINT64_MAX: Final[int] = 2**64 - 1
_UNIT_SECONDS: Final[dict[str, int]] = {"s": 1, "m": 60, "h": 3600, "d": 86400}
# Limit the numeric component before int conversion; no whitespace or path syntax.
_INTERVAL_PATTERN = re.compile(r"([1-9][0-9]{0,4})([smhd])")


@dataclass(frozen=True, slots=True)
class BarInterval:
    """Validated integer-second duration dividing a UTC day exactly."""

    seconds: int

    def __post_init__(self) -> None:
        if type(self.seconds) is not int:
            raise TypeError("Interval seconds must be a Python integer")
        if not 1 <= self.seconds <= _SECONDS_PER_DAY:
            raise ValueError("Interval must be between 1 and 86400 seconds")
        if _SECONDS_PER_DAY % self.seconds:
            raise ValueError("Interval must divide 86400 seconds exactly")

    @property
    def ns(self) -> int:
        """Return the exact duration in nanoseconds."""
        return self.seconds * NS_PER_SECOND

    @property
    def name(self) -> str:
        """Return the unique physical label, independent of input alias."""
        for unit in ("d", "h", "m", "s"):
            factor = _UNIT_SECONDS[unit]
            if self.seconds % factor == 0:
                return f"{self.seconds // factor}{unit}"
        raise AssertionError("Validated interval must have a seconds label")

    def bucket_bounds(self, ts_event: int) -> tuple[int, int]:
        """Return half-open UTC epoch bounds using checked integer arithmetic.

        This scalar reference helper does not establish a publication time.
        The exclusive end must fit the non-nullable uint64 OHLCV schema.
        """
        if type(ts_event) is not int:
            raise TypeError("ts_event must be a Python integer in nanoseconds")
        if not 0 <= ts_event <= _UINT64_MAX:
            raise ValueError("ts_event is outside uint64 range")
        width = self.ns
        start = (ts_event // width) * width
        end = start + width
        if end > _UINT64_MAX:
            raise OverflowError("Exclusive bucket end is outside uint64 range")
        return start, end


IntervalLike = BarInterval | str | int


def parse_interval(value: IntervalLike) -> BarInterval:
    """Normalize an interval object, integer seconds, or explicit unit alias.

    Examples: 60, "60s" and "1m" resolve to the same BarInterval.
    Reject ambiguous, fractional or noncanonical input syntax explicitly.
    """
    if isinstance(value, BarInterval):
        return value
    if type(value) is int:
        return BarInterval(value)
    if not isinstance(value, str):
        raise TypeError("Interval must be an integer number of seconds or a unit string")
    match = _INTERVAL_PATTERN.fullmatch(value)
    if match is None:
        raise ValueError("Use a positive integer followed by s, m, h or d")
    return BarInterval(int(match[1]) * _UNIT_SECONDS[match[2]])
