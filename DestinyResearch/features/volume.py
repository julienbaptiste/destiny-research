"""
volume.py — Intraday trade volume computation from MBO data.

Atomic feature module — pure transformation, no I/O.
The caller is responsible for loading and filtering the table
(RTH or full-day) before passing it here.

MBO is the correct source for volume: it is the raw event stream where
each action is explicitly labeled. MBP-1 reflects the book state and
should not be used for action-based metrics.

Typical usage
-------------
import DestinyResearch as dr
from DestinyResearch.features.volume import compute_volume

contract = "ESZ25"  # Explicit contract

# RTH only
tbl = dr.read("mbo", contract, date="2025-10-10", window="us")
profile = compute_volume(tbl, bin_minutes=30)

# Full day (no RTH filter)
tbl = dr.read("mbo", contract, date="2025-10-10")
profile = compute_volume(tbl, bin_minutes=30)
"""

from __future__ import annotations

import duckdb
import pandas as pd
import pyarrow as pa


def compute_volume(
    table: pa.Table,
    bin_minutes: int = 30,
) -> pd.DataFrame:
    """Compute the intraday trade volume profile from a MBO Arrow table.

    Bins the session into fixed-width time intervals and counts the number
    of trades (action='TRADE') per bin. Also reports total event count
    per bin (all actions) as a secondary activity metric.

    Timestamp
    ---------
    Uses ts_event (exchange matching engine timestamp) for time binning —
    consistent with compute_spread() and compute_depth().

    Parameters
    ----------
    table : pa.Table
        MBO Arrow table. Must contain columns:
            ts_event (uint64 / int64, nanoseconds UTC epoch)
            action   (string, e.g. 'ADD', 'CANCEL', 'TRADE', ...)
        Typically the output of dr.read("mbo", ...).
        No filtering is applied here — the caller decides the time scope.
    bin_minutes : int
        Width of each time bin in minutes. Default 30.

    Returns
    -------
    pd.DataFrame with one row per time bin, columns:
        time_bin    : datetime.time (UTC, start of the bin)
                      Date-stripped for cross-day comparability.
        n_trades    : int   — number of TRADE events in the bin
        n_events    : int   — total number of MBO events in the bin
                      (all actions: ADD, CANCEL, TRADE, FILL, etc.)
                      Useful for computing OTR in aggregate_volume_profiles.

    Notes
    -----
    - Partial fills on CME: each fill of a resting order generates a
      separate TRADE event in the MBO stream. n_trades therefore counts
      individual fill events, not unique aggressor orders. This is
      consistent with how n_trades is counted in get_contract_stats().
    - Bins with zero trades but non-zero events (e.g. pure quoting periods)
      will still appear in the output — the GROUP BY is on all events,
      not just trades. This avoids silent gaps in the profile.
    - Empty bins (no events at all) are not returned — DuckDB GROUP BY
      omits groups with no rows. Reindex with a fixed grid if needed.

    Example
    -------
    >>> profile = compute_volume(tbl, bin_minutes=30)
    >>> profile.head()
       time_bin  n_trades  n_events
    0  13:30:00      8423    712045
    1  14:00:00      9201    834120
    """
    if bin_minutes <= 0:
        raise ValueError(f"bin_minutes must be positive, got {bin_minutes}")

    # Validate required columns
    required = {"ts_event", "action"}
    missing = required - set(table.schema.names)
    if missing:
        raise ValueError(
            f"Table is missing required columns: {missing}. "
            f"Available columns: {table.schema.names}"
        )

    if len(table) == 0:
        return pd.DataFrame(columns=["time_bin", "n_trades", "n_events"])

    # ------------------------------------------------------------------
    # DuckDB computation — single pass over the MBO stream.
    #
    # Steps:
    #   1. Convert ts_event (ns epoch int) to TIMESTAMPTZ via to_timestamp().
    #   2. Bin by time-of-day using time_bucket().
    #   3. Count TRADE events and total events per bin in one GROUP BY pass.
    #      FILTER syntax avoids a second scan for the trade count.
    # ------------------------------------------------------------------

    bin_interval = f"INTERVAL '{bin_minutes} minutes'"

    sql = f"""
        SELECT
            time_bucket(
                {bin_interval},
                to_timestamp(CAST(ts_event AS DOUBLE) / 1e9)
            )                                               AS bin_ts,
            COUNT(*) FILTER (WHERE action = 'TRADE')        AS n_trades,
            COUNT(*)                                        AS n_events
        FROM tbl
        GROUP BY bin_ts
        ORDER BY bin_ts
    """

    con = duckdb.connect()
    con.register("tbl", table)
    result = con.execute(sql).df()
    con.close()

    # Strip date — keep time-of-day only for cross-day comparability
    result["bin_ts"] = pd.to_datetime(result["bin_ts"], utc=True)
    result["time_bin"] = result["bin_ts"].dt.time

    result = result.drop(columns=["bin_ts"])
    result = result[["time_bin", "n_trades", "n_events"]]

    result["n_trades"] = result["n_trades"].astype(int)
    result["n_events"] = result["n_events"].astype(int)

    return result


def aggregate_volume_profiles(
    profiles: list[pd.DataFrame],
) -> pd.DataFrame:
    """Average volume profiles across multiple days.

    Takes a list of per-day DataFrames from compute_volume() and returns
    a single DataFrame with mean and standard deviation across days for
    each time bin.

    Parameters
    ----------
    profiles : list of pd.DataFrame
        Each element is the output of compute_volume() for one trading day.
        All DataFrames should cover the same session (same bin_minutes,
        same RTH window). Missing bins are handled gracefully via skipna.

    Returns
    -------
    pd.DataFrame with columns:
        time_bin               : datetime.time — time-of-day (UTC)
        n_trades_mean          : float — mean trade count per bin across days
        n_trades_std           : float — std of trade count across days
                                 Used for confidence intervals in plots.
        n_events_mean          : float — mean total event count per bin
        n_days                 : int   — number of days contributing to this bin

    Notes
    -----
    n_trades_std captures day-to-day variability in volume at each
    time-of-day — it is the right metric for confidence intervals in
    seasonality plots. A wide confidence interval at a given bin means
    volume is unstable at that time across trading days (e.g. around
    scheduled macro releases).
    """
    if not profiles:
        raise ValueError("profiles list is empty.")

    combined = pd.concat(profiles, ignore_index=True)

    agg = (
        combined
        .groupby("time_bin", sort=True)
        .agg(
            n_trades_mean=("n_trades", "mean"),
            n_trades_std=("n_trades", "std"),    # cross-day variability
            n_events_mean=("n_events", "mean"),
            n_days=("n_trades", "count"),         # days with data for this bin
        )
        .reset_index()
    )

    return agg

# R0.5A volume/activity V1. Legacy functions above remain unchanged.
# New functions use explicit UTC scopes and return typed Arrow outputs.
from collections.abc import Sequence

import pyarrow.compute as pc

from DestinyResearch.data.derived.intervals import IntervalLike, parse_interval
from ingestion.schema import Flags, UNDEF_PRICE


_U64_MAX = 2**64 - 1
_NS_DAY = 86_400_000_000_000
_BATCH_ROWS = 262_144
_VOLUME_FIELDS = ("n_trades", "volume", "buy_volume", "sell_volume", "unknown_volume")
_TRADE_COLUMNS = {
    "ts_event": pa.uint64(), "size": pa.uint32(), "price": pa.int64(),
    "flags": pa.uint8(), "side": pa.string(),
}
_BAR_COLUMNS = {
    name: pa.uint64() for name in ("ts_start", "ts_end", *_VOLUME_FIELDS)
}


def _scope(start_ns: int, end_ns: int, interval: IntervalLike) -> int:
    """Bound each aggregation to one contiguous, aligned scope <= 24h."""
    width = parse_interval(interval).ns
    if type(start_ns) is not int or type(end_ns) is not int:
        raise TypeError("Scope bounds must be integer UTC epoch nanoseconds")
    if not 0 <= start_ns < end_ns <= _U64_MAX:
        raise ValueError("Invalid half-open scope")
    if end_ns - start_ns > _NS_DAY or start_ns % width or end_ns % width:
        raise ValueError("Scope must be aligned to interval and at most 24 hours")
    return width


def _batches(data, required: dict[str, pa.DataType]):
    """Project and validate bounded batches; never materialize an entire reader."""
    if not isinstance(data, (pa.Table, pa.RecordBatchReader)):
        raise TypeError("Expected an Arrow Table or RecordBatchReader")
    if len(set(data.schema.names)) != len(data.schema.names):
        raise ValueError("Duplicate input column names")
    for name, dtype in required.items():
        if name not in data.schema.names:
            raise ValueError(f"Missing column: {name}")
        actual = data.schema.field(name).type
        if pa.types.is_dictionary(actual) and dtype == pa.string():
            actual = actual.value_type
        if actual != dtype:
            raise TypeError(f"{name}: expected {dtype}, got {actual}")
    batches = data.select(list(required)).to_batches(max_chunksize=_BATCH_ROWS) if isinstance(data, pa.Table) else data
    for incoming in batches:
        # External readers can emit larger batches than our processing bound.
        for offset in range(0, incoming.num_rows, _BATCH_ROWS):
            batch = incoming.slice(offset, _BATCH_ROWS)
            columns = []
            for name, dtype in required.items():
                col = batch.column(batch.schema.get_field_index(name))
                if pa.types.is_dictionary(col.type):
                    col = pc.cast(col, dtype)
                if col.null_count:
                    raise ValueError(f"Null value in {name}")
                columns.append(col)
            yield pa.RecordBatch.from_arrays(columns, names=list(required))


def _merge_counts(target: dict, key: int, values: Sequence[int]) -> None:
    """Merge using exact Python integers; fail rather than wrap uint64 counts."""
    row = target.setdefault(key, [0] * len(values))
    for i, value in enumerate(values):
        updated = row[i] + int(value)
        if not 0 <= updated <= _U64_MAX:
            raise OverflowError("Volume/activity count outside uint64 range")
        row[i] = updated


def _scope_sql(clock: str, start_ns: int, end_ns: int) -> str:
    # Only validated column names and integers are interpolated.
    return f"{clock} >= {start_ns}::UBIGINT AND {clock} < {end_ns}::UBIGINT"


def _eligible_sql() -> str:
    """Same eligibility as OHLCV V1 (no side inference or anomaly repair)."""
    return f"price != {UNDEF_PRICE} AND size > 0 AND (flags & {int(Flags.F_SNAPSHOT)}) = 0"


def _validate_sides(con) -> None:
    if con.execute("SELECT COUNT(*) FROM batch WHERE side NOT IN ('BID','ASK','NONE')").fetchone()[0]:
        raise ValueError("Noncanonical aggressor side")


def _query_batches(data, required, sql, *, check_sides=False):
    """Vectorized aggregation per bounded batch, using exact integer SQL sums."""
    with duckdb.connect() as con:
        con.execute("SET threads = 2")
        for batch in _batches(data, required):
            con.register("batch", pa.Table.from_batches([batch]))
            try:
                if check_sides:
                    _validate_sides(con)
                yield from con.execute(sql).fetchall()
            finally:
                con.unregister("batch")


def _volume_result(counts: dict, width: int) -> pa.Table:
    """Return sparse absolute UTC buckets and derived descriptive metrics."""
    rows = []
    seconds = width / 1e9
    for start, (n, volume, buy, sell, unknown) in sorted(counts.items()):
        known = buy + sell
        rows.append({
            "ts_start": start, "ts_end": start + width,
            "n_trades": n, "volume": volume, "buy_volume": buy,
            "sell_volume": sell, "unknown_volume": unknown,
            "average_trade_size": volume / n if n else None,
            "trade_intensity": n / seconds, "volume_intensity": volume / seconds,
            "signed_volume": buy - sell,
            "trade_volume_imbalance": (buy - sell) / known if known else None,
            "unknown_volume_fraction": unknown / volume if volume else None,
        })
    schema = pa.schema([
        *(pa.field(name, pa.uint64(), nullable=False)
          for name in ("ts_start", "ts_end", *_VOLUME_FIELDS)),
        pa.field("average_trade_size", pa.float64()),
        pa.field("trade_intensity", pa.float64(), nullable=False),
        pa.field("volume_intensity", pa.float64(), nullable=False),
        # Signed difference can exceed int64 even if total fits uint64.
        pa.field("signed_volume", pa.decimal128(20, 0), nullable=False),
        pa.field("trade_volume_imbalance", pa.float64()),
        pa.field("unknown_volume_fraction", pa.float64()),
    ])
    return pa.Table.from_pylist(rows, schema=schema)


def compute_trade_volume(
    data: pa.Table | pa.RecordBatchReader, *, start_ns: int, end_ns: int,
    interval: IntervalLike = "30m", source: str = "trades",
    source_interval: IntervalLike | None = None,
) -> pa.Table:
    """Aggregate eligible prints or final OHLCV bars into exact UTC buckets.

    Caller supplies a single contract and complete, deduplicated source coverage
    for the requested event-time scope, including adjacent physical files where
    needed. Do not prefilter tape on receive time. Input lineage and acquisition
    completeness are caller responsibilities. Sparse output does not imply zero
    volume or closure in omitted bins. Rates use nominal full bucket duration.
    This is descriptive event-time analysis, not a causal release schedule.

    For source='ohlcv', source_interval must divide interval exactly; bars must
    be aligned and fully contained. Duplicate in-scope bar starts are rejected.
    """
    width = _scope(start_ns, end_ns, interval)
    counts: dict[int, list[int]] = {}
    if source == "trades":
        if source_interval is not None:
            raise ValueError("source_interval applies only to OHLCV")
        sql = f"""
            SELECT (ts_event // {width}::UBIGINT) * {width}::UBIGINT AS bucket,
                   COUNT(*), SUM(size),
                   COALESCE(SUM(size) FILTER (WHERE side = 'BID'), 0),
                   COALESCE(SUM(size) FILTER (WHERE side = 'ASK'), 0),
                   COALESCE(SUM(size) FILTER (WHERE side = 'NONE'), 0)
            FROM batch
            WHERE {_scope_sql("ts_event", start_ns, end_ns)} AND {_eligible_sql()}
            GROUP BY bucket
        """
        for bucket, *values in _query_batches(data, _TRADE_COLUMNS, sql, check_sides=True):
            _merge_counts(counts, bucket, values)
    elif source == "ohlcv":
        if source_interval is None:
            raise ValueError("OHLCV source_interval is required")
        small = parse_interval(source_interval).ns
        if width % small:
            raise ValueError("Source interval must divide target interval")
        seen: set[int] = set()
        for batch in _batches(data, _BAR_COLUMNS):
            # Bars are already aggregated. Only in-scope rows are materialized.
            mask = pc.and_(pc.less(batch["ts_start"], pa.scalar(end_ns, pa.uint64())),
                           pc.greater(batch["ts_end"], pa.scalar(start_ns, pa.uint64())))
            for row in batch.filter(mask).to_pylist():
                s, e = row["ts_start"], row["ts_end"]
                if not (start_ns <= s < e <= end_ns and s % small == 0 and e - s == small):
                    raise ValueError("Misaligned or partially contained OHLCV bar")
                if s in seen:
                    raise ValueError("Duplicate OHLCV bar")
                seen.add(s)
                n, v, b, a, u = (row[k] for k in _VOLUME_FIELDS)
                if not (0 < n <= v and v == b + a + u):
                    raise ValueError("Inconsistent OHLCV count or volume")
                _merge_counts(counts, (s // width) * width, (n, v, b, a, u))
    else:
        raise ValueError("source must be 'trades' or 'ohlcv'")
    return _volume_result(counts, width)


def compute_message_activity(
    data: pa.Table | pa.RecordBatchReader, *, start_ns: int, end_ns: int,
    interval: IntervalLike = "30m", clock: str = "ts_event",
) -> pa.Table:
    """Count all canonical MBO rows, including recovery/control messages.

    This measures normalized feed activity, not unique exchange messages,
    organic order activity or trading volume. Explicit clock, same sparse
    scope/coverage contract as compute_trade_volume; never infer empty bins.
    """
    width = _scope(start_ns, end_ns, interval)
    if clock not in ("ts_event", "ts_recv"):
        raise ValueError("Unsupported clock")
    sql = f"""
        SELECT ({clock} // {width}::UBIGINT) * {width}::UBIGINT AS bucket, COUNT(*)
        FROM batch WHERE {_scope_sql(clock, start_ns, end_ns)} GROUP BY bucket
    """
    counts: dict[int, list[int]] = {}
    for bucket, count in _query_batches(data, {clock: pa.uint64()}, sql):
        _merge_counts(counts, bucket, (count,))
    schema = pa.schema([
        pa.field("ts_start", pa.uint64(), nullable=False),
        pa.field("ts_end", pa.uint64(), nullable=False),
        pa.field("n_messages", pa.uint64(), nullable=False),
        pa.field("message_intensity", pa.float64(), nullable=False),
    ])
    return pa.Table.from_pylist([
        {"ts_start": s, "ts_end": s + width, "n_messages": n[0],
         "message_intensity": n[0] / (width / 1e9)}
        for s, n in sorted(counts.items())
    ], schema=schema)


def compute_trade_size_stats(
    data: pa.Table | pa.RecordBatchReader, *, start_ns: int, end_ns: int,
    max_distinct_sizes: int = 100_000,
) -> pa.Table:
    """Exact frequency distribution of eligible print sizes (not parent orders).

    The histogram supports weighted moments and empirical quantiles without
    storing one observation per print. Fail if the explicit cardinality cap is
    exceeded; do not silently approximate or truncate the distribution.
    """
    _scope(start_ns, end_ns, "1s")
    if type(max_distinct_sizes) is not int or max_distinct_sizes <= 0:
        raise ValueError("max_distinct_sizes must be a positive integer")
    sql = f"""
        SELECT size, COUNT(*) FROM batch
        WHERE {_scope_sql("ts_event", start_ns, end_ns)} AND {_eligible_sql()}
        GROUP BY size
    """
    counts: dict[int, list[int]] = {}
    for size, n in _query_batches(data, _TRADE_COLUMNS, sql, check_sides=True):
        _merge_counts(counts, size, (n,))
        if len(counts) > max_distinct_sizes:
            raise ValueError("Trade size histogram cardinality cap exceeded")
    return pa.Table.from_pylist(
        [{"size": size, "n_trades": n[0]} for size, n in sorted(counts.items())],
        schema=pa.schema([pa.field("size", pa.uint32(), nullable=False),
                          pa.field("n_trades", pa.uint64(), nullable=False)]),
    )


def aggregate_trade_volume_profiles(
    profiles: Sequence[tuple[int, pa.Table]], *, interval: IntervalLike = "30m",
) -> pd.DataFrame:
    """Equal-session descriptive statistics aligned by explicit session origins.

    Each pair is (session_origin_ns, one contract's volume profile). Origins
    must be distinct; all profiles must have the same interval. Caller ensures
    comparable session definitions and coverage. Missing bins remain missing;
    standard deviation measures dispersion, not confidence intervals.
    Only additive counts/volumes are averaged here (no mean-of-ratios).
    """
    width = parse_interval(interval).ns
    seen_origins = set()
    rows = []
    for origin, profile in profiles:
        if type(origin) is not int or origin < 0 or origin % width or origin in seen_origins:
            raise ValueError("Session origins must be distinct and aligned")
        seen_origins.add(origin)
        seen_offsets = set()
        for row in profile.select(["ts_start", "ts_end", *_VOLUME_FIELDS]).to_pylist():
            offset = row["ts_start"] - origin
            if (not 0 <= offset < _NS_DAY or offset % width
                    or row["ts_end"] - row["ts_start"] != width or offset in seen_offsets):
                raise ValueError("Invalid or duplicate session-relative bucket")
            seen_offsets.add(offset)
            rows.append({"offset_ns": offset, **{k: row[k] for k in _VOLUME_FIELDS}})
    columns = ["offset_ns", "n_days", *(f"{k}_{stat}" for k in _VOLUME_FIELDS for stat in ("mean", "std"))]
    if not rows:
        return pd.DataFrame(columns=columns)
    frame = pd.DataFrame(rows)
    grouped = frame.groupby("offset_ns", sort=True)
    stats = grouped.agg(**{
        f"{k}_{stat}": (k, stat) for k in _VOLUME_FIELDS for stat in ("mean", "std")
    })
    stats["n_days"] = grouped.size()
    return stats.reset_index()[columns]
