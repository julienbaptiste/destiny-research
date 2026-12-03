"""Exact integer filters for Research observation windows and Arrow tables."""
from __future__ import annotations

from collections.abc import Sequence

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from ingestion.research_windows import research_intervals
from ingestion.sessions import SessionInterval
from .paths import DateLike, parse_date


def _interval_union(intervals: Sequence[SessionInterval]) -> tuple[SessionInterval, ...]:
    """Merge touching/overlapping ranges; never bridge an actual gap."""
    merged = []
    for item in sorted(intervals, key=lambda i: (i.start_ns, i.end_ns)):
        if merged and item.start_ns <= merged[-1].end_ns:
            merged[-1] = SessionInterval(merged[-1].start_ns, max(merged[-1].end_ns, item.end_ns))
        else:
            merged.append(item)
    return tuple(merged)


def arrow_predicate(intervals: Sequence[SessionInterval], clock: str = "ts_recv",
                    *, end_clock: str | None = None) -> ds.Expression:
    """Build a balanced disjunction; bars require full interval containment."""
    field = ds.field(clock)
    upper = ds.field(end_clock) if end_clock is not None else field
    expressions = []
    for i in _interval_union(intervals):
        lo = ds.scalar(pa.scalar(i.start_ns, type=pa.uint64()))
        hi = ds.scalar(pa.scalar(i.end_ns, type=pa.uint64()))
        expressions.append((field >= lo) & (upper <= hi if end_clock else upper < hi))
    if not expressions:
        return ds.scalar(False)
    while len(expressions) > 1:
        expressions = [expressions[i] | expressions[i + 1] if i + 1 < len(expressions)
                       else expressions[i] for i in range(0, len(expressions), 2)]
    return expressions[0]


def filter_window(table: pa.Table, product: str, date: DateLike, window: str,
                  *, clock: str | None = None) -> pa.Table:
    """Filter an existing Arrow table to an explicitly named Research window.

    Parameters
    ----------
    table : pyarrow.Table
        Table containing an integer nanosecond clock column.
    product : str
        Registered product ticker.
    date : str or datetime.date
        Local civil date of the observation window.
    window : str
        Named profile from windows(product).
    clock : str, optional
        Default ts_recv for event tables. For bars (ts_start/ts_end), both
        bounds are required and only fully contained bars are retained.

    Returns
    -------
    pyarrow.Table
        Selected rows, with original schema and order preserved.

    Examples
    --------
    >>> filter_window(table, "NIY", "2025-06-16", "asia")
    """
    is_bar = clock == "ts_start" or bool({"ts_start", "ts_end"} & set(table.column_names))
    if is_bar:
        if clock not in (None, "ts_start") or not {"ts_start", "ts_end"} <= set(table.column_names):
            raise ValueError("Bar filtering requires both ts_start and ts_end; use ts_start clock")
        timestamps, ends = table["ts_start"], table["ts_end"]
    else:
        timestamps, ends = table[clock if clock is not None else "ts_recv"], None
    if timestamps.type != pa.uint64() or (ends is not None and ends.type != pa.uint64()):
        raise TypeError("Window filtering requires canonical uint64 nanosecond clocks")
    mask = None
    for interval in _interval_union(research_intervals(product, parse_date(date), window)):
        lo = pa.scalar(interval.start_ns, type=pa.uint64())
        hi = pa.scalar(interval.end_ns, type=pa.uint64())
        current = pc.and_(pc.greater_equal(timestamps, lo),
                          pc.less_equal(ends, hi) if ends is not None else pc.less(timestamps, hi))
        mask = current if mask is None else pc.or_(mask, current)
    return table.slice(0, 0) if mask is None else table.filter(mask)


def with_datetime(table: pa.Table, col: str = "ts_recv", new_col: str | None = None) -> pa.Table:
    """Append an exact UTC timestamp[ns] display column without changing the source.

    Parameters
    ----------
    table : pyarrow.Table
        Table containing integer nanosecond timestamps.
    col : str, default "ts_recv"
        Source clock.
    new_col : str, optional
        Output name, default source name plus "_dt".

    Returns
    -------
    pyarrow.Table
        Table with an additional nanosecond-resolution UTC timestamp column.

    Raises
    ------
    ValueError
        If the output column already exists.
    """
    target = new_col or f"{col}_dt"
    if target in table.column_names:
        raise ValueError(f"Column already exists: {target}")
    if not pa.types.is_integer(table[col].type):
        raise TypeError("Expected integer nanosecond timestamps")
    signed = pc.cast(table[col], pa.int64(), safe=True)
    return table.append_column(target, pc.cast(signed, pa.timestamp("ns", tz="UTC"), safe=True))
