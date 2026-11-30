"""Exact integer filters for Research observation windows and Arrow tables."""
from __future__ import annotations

from collections.abc import Sequence

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from ingestion.research_windows import research_intervals
from ingestion.sessions import SessionInterval
from .paths import DateLike, parse_date


def arrow_predicate(intervals: Sequence[SessionInterval], clock: str = "ts_recv") -> ds.Expression:
    """Build a balanced disjunction of integer half-open intervals."""
    field = ds.field(clock)
    expressions = [(field >= ds.scalar(pa.scalar(i.start_ns, type=pa.uint64()))) &
                   (field < ds.scalar(pa.scalar(i.end_ns, type=pa.uint64()))) for i in intervals]
    if not expressions:
        return ds.scalar(False)
    while len(expressions) > 1:
        expressions = [expressions[i] | expressions[i + 1] if i + 1 < len(expressions)
                       else expressions[i] for i in range(0, len(expressions), 2)]
    return expressions[0]


def filter_window(table: pa.Table, product: str, date: DateLike, window: str,
                  *, clock: str = "ts_recv") -> pa.Table:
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
    clock : str, default "ts_recv"
        Integer nanosecond timestamp column.

    Returns
    -------
    pyarrow.Table
        Selected rows, with original schema and order preserved.

    Examples
    --------
    >>> filter_window(table, "NIY", "2025-06-16", "asia")
    """
    timestamps = table[clock]
    if timestamps.type != pa.uint64():
        raise TypeError("Window filtering requires the canonical uint64 nanosecond clock")
    mask = None
    for interval in research_intervals(product, parse_date(date), window):
        current = pc.and_(pc.greater_equal(timestamps, pa.scalar(interval.start_ns, type=pa.uint64())),
                          pc.less(timestamps, pa.scalar(interval.end_ns, type=pa.uint64())))
        mask = current if mask is None else pc.or_(mask, current)
    return table.filter(mask)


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
