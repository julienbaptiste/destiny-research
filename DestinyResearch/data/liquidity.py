"""Reference-window trade aggregates, independent of the roll policy."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Literal
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa

from ingestion.calendars import historical_calendar
from ingestion.research_windows import research_intervals
from ingestion.schema import Flags
from ingestion.sessions import NS_PER_DAY, SessionInterval, session_where_clause
from .catalog import contracts, windows
from .paths import DateLike, RootLike, parse_date, partition_path, product_config

Metric = Literal["volume", "n_trades"]
Reference = Literal["window", "exchange"]
_EPOCH = date(1970, 1, 1)
_SCHEMA = pa.schema([
    ("contract", pa.string()), ("volume", pa.uint64()), ("n_trades", pa.uint64()),
])


class SelectionUnavailable(ValueError):
    """No defensible selection from the available reference information."""


def resolve_window(product: str, window: str | None) -> str:
    """A single registered observation profile may be inferred; ambiguity fails."""
    enabled = windows(product)
    if window is None:
        if len(enabled) != 1:
            raise ValueError(f"Choose window explicitly for {product}: {enabled}")
        return enabled[0]
    if window != "exchange" and window not in enabled:
        raise ValueError(f"Unknown window {product}/{window}; use {enabled} or exchange")
    return window


def scheduled_intervals(calendar, day: date, window: str) -> tuple[SessionInterval, ...]:
    """Intersect observation intervals with the explicit scheduled calendar."""
    try:
        session = calendar.session_intervals(day)
    except KeyError as exc:
        raise SelectionUnavailable(f"Unqualified calendar date: {day}") from exc
    if not session or window == "exchange":
        return session
    return tuple(
        SessionInterval(max(a.start_ns, b.start_ns), min(a.end_ns, b.end_ns))
        for a in session for b in research_intervals(calendar.product, day, window)
        if max(a.start_ns, b.start_ns) < min(a.end_ns, b.end_ns)
    )


def physical_labels(product: str, intervals: tuple[SessionInterval, ...]) -> tuple[date, ...]:
    """Resolve labels using the R0.4-audited provider partition conventions.

    Databento partitions on UTC receive date. HKEX continuous session labels
    are the local opening civil date, including its outgoing evening session.
    These rules apply to the currently qualified provider corpus only.
    """
    provider = product_config(product)["provider"]
    labels = set()
    for interval in intervals:
        if provider == "databento":
            labels.update(
                _EPOCH + timedelta(days=n)
                for n in range(interval.start_ns // NS_PER_DAY,
                               (interval.end_ns - 1) // NS_PER_DAY + 1)
            )
        elif provider == "HKEX":
            # Use the interval opening date, not the next civil day's close.
            seconds = interval.start_ns // 1_000_000_000
            local = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds)
            labels.add(local.astimezone(ZoneInfo("Asia/Hong_Kong")).date())
        else:
            raise ValueError(f"No reviewed physical label policy: {provider}")
    return tuple(sorted(labels))


def aggregate_liquidity(product: str, intervals: tuple[SessionInterval, ...],
                        *, data_root: RootLike = None) -> pa.Table:
    """Scan only reference partitions and four projected columns, sequentially.

    The candidate universe is discovered exclusively from reference labels.
    Require all expected reference labels for each observed outright; no
    missing partition is silently treated as a zero-volume observation.
    This checks physical presence, not acquisition completeness.
    """
    labels = physical_labels(product, intervals)
    if not labels:
        raise SelectionUnavailable("Empty reference window")
    by_day = {
        label: {c for c in contracts(product, date=label, data_root=data_root)
                if "_CAL_" not in c}
        for label in labels
    }
    if any(not symbols for symbols in by_day.values()):
        raise SelectionUnavailable(f"Missing outright reference partition(s): {labels}")
    universe = set.union(*by_day.values())
    if any(symbols != universe for symbols in by_day.values()):
        raise SelectionUnavailable("Incomplete reference universe across physical labels")
    predicate = session_where_clause(intervals)
    # Snapshot records and invalid receive clocks are not eligible observations.
    # TRADE is the only print action; never double-count FILL or CANCEL.
    excluded = int(Flags.F_SNAPSHOT | Flags.F_BAD_TS_RECV)
    sql = f"""
        SELECT COALESCE(SUM(CAST(size AS UHUGEINT)), 0), COUNT(*)
        FROM read_parquet(?, hive_partitioning=false)
        WHERE action = 'TRADE' AND ({predicate})
          AND (CAST(flags AS INTEGER) & {excluded}) = 0
    """
    rows = []
    with duckdb.connect(config={"memory_limit": "2GB", "threads": 2}) as con:
        for contract in sorted(universe):
            paths = [str(partition_path("mbo", contract, label, data_root)) for label in labels]
            volume, count = con.execute(sql, [paths]).fetchone()
            rows.append(dict(contract=contract, volume=int(volume), n_trades=int(count)))
    return pa.Table.from_pylist(rows, schema=_SCHEMA)


def get_contract_liquidity(product: str, date: DateLike, *,
                           window: str | None = None,
                           data_root: RootLike = None) -> pa.Table:
    """Compute descriptive liquidity on one completed scheduled reference date.

    Parameters
    ----------
    product : str
        Registered product.
    date : str or datetime.date
        Scheduled exchange trading date, NOT physical partition date.
    window : str, optional
        Named Research window intersected with the product calendar, or
        "exchange" for all scheduled continuous intervals. Required if the
        product has multiple named windows.
    data_root : str or pathlib.Path, optional
        Override the configured data directory.

    Returns
    -------
    pyarrow.Table
        Outright contract, volume (sum of executed lots), n_trades (canonical
        TRADE row count), including zero observations. uint64 metrics.

    Notes
    -----
    This is descriptive on the supplied date. Do not select the same day's
    contract from it for causal research. Use get_front_contract or
    get_roll_schedule. Filter by ts_recv on half-open scheduled intervals;
    exclude F_SNAPSHOT and F_BAD_TS_RECV. Physical presence is not proof of
    complete historical acquisition or instrument listing coverage.
    """
    day = parse_date(date)
    name = resolve_window(product, window)
    return aggregate_liquidity(product, scheduled_intervals(historical_calendar(product), day, name),
                               data_root=data_root)
