"""Exact UTC session primitives and explicit exchange calendar resolution.

Regular templates describe scheduled continuous trading on ordinary days,
not actual market status, expiry-specific hours or a verified holiday calendar.
A calendar must be supplied explicitly for authoritative trading-date lookup.
Physical provider partition dates are deliberately outside this module.
"""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from types import MappingProxyType
from typing import Iterable, Mapping
from zoneinfo import ZoneInfo
import re

from ingestion.market_config import MARKET_CONFIG

NS_PER_SECOND = 1_000_000_000
NS_PER_DAY = 86_400 * NS_PER_SECOND
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ONE_DAY = timedelta(days=1)
SESSION_PROFILES = frozenset((
    "CME_EQUITY",
    "EUREX_EXTENDED",
    "EUREX_STANDARD",
    "HKEX_INDEX",
))


def session_profile(product: str) -> str:
    """Resolve the schedule profile from the single instrument registry."""
    try:
        profile = MARKET_CONFIG[product]["session_profile"]
    except KeyError as exc:
        raise ValueError(f"Unknown product or missing session profile: {product}") from exc
    if profile not in SESSION_PROFILES:
        raise ValueError(f"Unknown session profile: {product}/{profile}")
    return profile


@dataclass(frozen=True, slots=True, order=True)
class SessionInterval:
    """A nonempty half-open absolute UTC interval in integer nanoseconds."""

    start_ns: int
    end_ns: int

    def __post_init__(self) -> None:
        if type(self.start_ns) is not int or type(self.end_ns) is not int:
            raise TypeError("Session bounds must be integer nanoseconds")
        if not 0 <= self.start_ns < self.end_ns <= 2**64 - 1:
            raise ValueError("Invalid uint64 session bounds")

    def contains(self, timestamp_ns: int) -> bool:
        return self.start_ns <= timestamp_ns < self.end_ns


def datetime_to_ns(value: datetime) -> int:
    """Convert an aware datetime without a floating-point epoch conversion."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("An explicit timezone is required")
    delta = value.astimezone(timezone.utc) - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * NS_PER_SECOND + delta.microseconds * 1_000


def local_boundary_ns(day: date, clock: time, tz: str) -> int:
    """Resolve a local wall-clock boundary; reject nonexistent or ambiguous times."""
    if clock.tzinfo is not None:
        raise ValueError("Pass a naive wall-clock time and a separate IANA zone")
    zone = ZoneInfo(tz)
    wall = datetime.combine(day, clock)
    candidates = set()
    for fold in (0, 1):
        candidate = wall.replace(tzinfo=zone, fold=fold)
        roundtrip = candidate.astimezone(timezone.utc).astimezone(zone)
        if roundtrip.replace(tzinfo=None) == wall:
            candidates.add(datetime_to_ns(candidate))
    if len(candidates) != 1:
        raise ValueError(f"Ambiguous or nonexistent boundary: {wall} {tz}")
    return candidates.pop()


def utc_day_bounds(day: date) -> SessionInterval:
    """Return midnight-to-midnight UTC, independent of host timezone."""
    start = datetime_to_ns(datetime.combine(day, time(), timezone.utc))
    return SessionInterval(start, start + NS_PER_DAY)


def local_interval(day: date, start: time, end: time, tz: str) -> SessionInterval:
    """Resolve an interval on one local civil date; require explicit overnight dates."""
    return SessionInterval(local_boundary_ns(day, start, tz), local_boundary_ns(day, end, tz))


def _validate_intervals(intervals: Iterable[SessionInterval]) -> tuple[SessionInterval, ...]:
    ordered = tuple(sorted(intervals))
    if any(a.end_ns > b.start_ns for a, b in zip(ordered, ordered[1:])):
        raise ValueError("Session intervals must not overlap")
    return ordered


def session_where_clause(intervals: Iterable[SessionInterval], ts_col: str = "ts_recv") -> str:
    """Build a predicate on the original integer column (row-group pushdown friendly)."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ts_col):
        raise ValueError("Expected a simple timestamp column identifier")
    ordered = _validate_intervals(intervals)
    if not ordered:
        return "FALSE"
    col = f'"{ts_col}"'
    return "(" + " OR ".join(
        f"({col} >= {i.start_ns} AND {col} < {i.end_ns})" for i in ordered
    ) + ")"


def regular_session_intervals(product: str, day: date) -> tuple[SessionInterval, ...]:
    """Ordinary-day templates, NOT a holiday/expiry calendar.

    HKEX returns daytime only; append a verified previous evening interval
    explicitly when building the trading-date calendar. Weekends and holidays
    must be resolved by the caller, not inferred from these templates.
    """
    profile = session_profile(product)
    if profile == "CME_EQUITY":
        return (SessionInterval(
            local_boundary_ns(day - _ONE_DAY, time(17), "America/Chicago"),
            local_boundary_ns(day, time(16), "America/Chicago"),
        ),)
    if profile == "EUREX_EXTENDED":
        # Extended Asian-hours opening is fixed in UTC; closing is local.
        return (SessionInterval(
            local_boundary_ns(day, time(0, 10), "UTC"),
            local_boundary_ns(day, time(22), "Europe/Berlin"),
        ),)
    if profile == "EUREX_STANDARD":
        return (local_interval(day, time(7, 50), time(22), "Europe/Berlin"),)
    if profile == "HKEX_INDEX":
        return (
            local_interval(day, time(9, 15), time(12), "Asia/Hong_Kong"),
            local_interval(day, time(13), time(16, 30), "Asia/Hong_Kong"),
        )
    raise RuntimeError(f"Unhandled session profile: {profile}")


def hkex_after_hours_interval(evening_date: date) -> SessionInterval:
    """Regular AHT template keyed by local opening date, not trading date.

    Supported rule epoch begins in 2025; future rule changes require review.
    The caller must verify that the evening actually trades and assign its
    next exchange trading date using calendar evidence.
    """
    if not date(2025, 1, 1) <= evening_date < date(2027, 1, 1):
        raise ValueError("HKEX AHT template outside reviewed 2025–2026 rule epoch")
    start = time(17, 15) if evening_date < date(2026, 7, 20) else time(17)
    return SessionInterval(
        local_boundary_ns(evening_date, start, "Asia/Hong_Kong"),
        local_boundary_ns(evening_date + _ONE_DAY, time(3), "Asia/Hong_Kong"),
    )


class SessionCalendar:
    """Explicit, versioned per-product schedule; empty tuple denotes closure.

    Unknown dates raise KeyError rather than silently assuming an ordinary day.
    Caller supplies verified calendar entries (including shortened sessions,
    expiry overrides where applicable, and T+1 assignment). Reverse lookup
    returns None when no supplied interval contains the timestamp; this does
    not distinguish closure from time outside the supplied calendar.
    """

    def __init__(
        self, product: str, version: str,
        entries: Mapping[date, Iterable[SessionInterval]],
    ) -> None:
        session_profile(product)
        if not version.strip() or not entries:
            raise ValueError("Calendar version and explicit entries are required")
        self.product = product
        self.version = version
        self._entries = MappingProxyType({
            day: _validate_intervals(intervals) for day, intervals in entries.items()
        })
        indexed = sorted(
            (interval, day) for day, intervals in self._entries.items() for interval in intervals
        )
        _validate_intervals(interval for interval, _ in indexed)
        self._indexed = tuple(indexed)
        self._starts = tuple(interval.start_ns for interval, _ in indexed)

    def session_intervals(self, trading_date: date) -> tuple[SessionInterval, ...]:
        return self._entries[trading_date]

    def is_trading_day(self, trading_date: date) -> bool:
        return bool(self.session_intervals(trading_date))

    def trading_date(self, timestamp_ns: int) -> date | None:
        """Binary search over absolute interval starts."""
        idx = bisect_right(self._starts, timestamp_ns) - 1
        if idx >= 0:
            interval, day = self._indexed[idx]
            if interval.contains(timestamp_ns):
                return day
        return None
