"""Bounded-memory, exact Trades Only -> OHLCV aggregation (RD.3.A.2).

No filesystem writes, source discovery, calendar lookup or causal release
model. Callers must supply the complete, verified dependency set; physical
fingerprints and publication checks belong to the subsequent core stages.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Iterable

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from ingestion.schema import Flags, Side, UNDEF_PRICE
from ingestion.sessions import NS_PER_DAY
from DestinyResearch.data.paths import DateLike, parse_date, product_config, product_from_contract
from .intervals import IntervalLike, parse_interval
from .schemas import OHLCV_SCHEMA, TRADES_SCHEMA


_UINT64_MAX = 2**64 - 1
_DECIMAL_MAX = 10**38 - 1
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1
_EPOCH = date(1970, 1, 1)
_LAST_COMPLETE_DAY_END = (_UINT64_MAX // NS_PER_DAY) * NS_PER_DAY
# Native sums of at most this many uint32 quantities fit in uint64.
_MAX_BLOCK_ROWS = 1_000_000
EXCLUSION_REASONS = ("undefined_price", "zero_size", "snapshot")


@dataclass(frozen=True, slots=True)
class TradeBatchSource:
    """One explicit physical tape and its ordered batches.

    row_count is the tape footer row count, not the upstream MBO row count.
    The latter is optional here; the publication layer must supply it from
    verified lineage. An input may be consumed only once.
    """

    contract: str
    physical_date: DateLike
    row_count: int
    batches: Iterable[pa.RecordBatch]
    mbo_row_count: int | None = None


@dataclass(frozen=True, slots=True)
class CountVolume:
    count: int = 0
    volume: int = 0

    def __add__(self, other: CountVolume) -> CountVolume:
        return CountVolume(self.count + other.count, self.volume + other.volume)


@dataclass(frozen=True, slots=True)
class AggregationStatistics:
    """Exact Python integer totals; reason-specific exclusions can overlap."""

    scanned: CountVolume
    target: CountVolume
    eligible: CountVolume
    excluded: CountVolume
    by_reason: tuple[tuple[str, CountVolume], ...]
    late: CountVolume
    n_unreliable_ts_recv: int
    source_count: int


@dataclass(frozen=True, slots=True)
class AggregationResult:
    bars: pa.Table
    stats: AggregationStatistics


@dataclass(slots=True)
class _Statistics:
    scanned: CountVolume = field(default_factory=CountVolume)
    target: CountVolume = field(default_factory=CountVolume)
    eligible: CountVolume = field(default_factory=CountVolume)
    excluded: CountVolume = field(default_factory=CountVolume)
    by_reason: dict[str, CountVolume] = field(
        default_factory=lambda: {name: CountVolume() for name in EXCLUSION_REASONS})


# Within a contract, the first four components of source_partition_key are
# constant. The date ordinal preserves ISO-date ordering without string
# comparisons or dependence on input iteration order.
_OrderKey = tuple[int, int, int]


def _uint64(value: int, name: str) -> int:
    if type(value) is not int or not 0 <= value <= _UINT64_MAX:
        raise OverflowError(f"{name} exceeds uint64")
    return value


def round_vwap(numerator: int, volume: int) -> int:
    """Round an exact signed rational to nearest integer, ties to even."""
    if type(numerator) is not int or type(volume) is not int:
        raise TypeError("VWAP requires Python integers")
    if volume <= 0:
        raise ValueError("VWAP requires positive volume")
    quotient, remainder = divmod(abs(numerator), volume)
    twice = 2 * remainder
    if twice > volume or (twice == volume and quotient % 2):
        quotient += 1
    return -quotient if numerator < 0 else quotient


@dataclass(slots=True)
class _Bucket:
    first_key: _OrderKey
    last_key: _OrderKey
    open: int
    high: int
    low: int
    close: int
    volume: int = 0
    n_trades: int = 0
    numerator: int = 0
    buy_volume: int = 0
    sell_volume: int = 0
    unknown_volume: int = 0
    max_ts_recv: int = 0
    n_late_trades: int = 0
    late_volume: int = 0
    n_unreliable_ts_recv: int = 0

    def add(self, key: _OrderKey, price: int, size: int, side: int,
            recv: int, reliable: bool, late: bool) -> None:
        if key < self.first_key:
            self.first_key, self.open = key, price
        if key > self.last_key:
            self.last_key, self.close = key, price
        if price > self.high:
            self.high = price
        if price < self.low:
            self.low = price
        # Both operands are Python ints, never NumPy int64. Accumulate without
        # premature decimal range checks: signed terms may cancel. Check the
        # final exact numerator so source traversal cannot affect acceptance.
        self.numerator += price * size
        self.volume += size
        self.n_trades += 1
        if side == 1:
            self.buy_volume += size
        elif side == 2:
            self.sell_volume += size
        else:
            self.unknown_volume += size
        if recv > self.max_ts_recv:
            self.max_ts_recv = recv
        if not reliable:
            self.n_unreliable_ts_recv += 1
        elif late:
            self.n_late_trades += 1
            self.late_volume += size

    def finish(self, start: int, end: int) -> tuple:
        if not -_DECIMAL_MAX <= self.numerator <= _DECIMAL_MAX:
            raise OverflowError("price_size_sum exceeds decimal128(38,0)")
        volume = _uint64(self.volume, "volume")
        count = _uint64(self.n_trades, "n_trades")
        if not volume or not count:
            raise ValueError("An emitted bucket must be nonempty")
        vwap = round_vwap(self.numerator, volume)
        if not _INT64_MIN <= vwap <= _INT64_MAX:
            raise OverflowError("VWAP exceeds int64")
        if not self.low <= min(self.open, self.close, vwap) <= max(
                self.open, self.close, vwap) <= self.high:
            raise ValueError("Inconsistent OHLC/VWAP")
        buy = _uint64(self.buy_volume, "buy_volume")
        sell = _uint64(self.sell_volume, "sell_volume")
        unknown = _uint64(self.unknown_volume, "unknown_volume")
        late_n = _uint64(self.n_late_trades, "n_late_trades")
        late_v = _uint64(self.late_volume, "late_volume")
        unreliable = _uint64(self.n_unreliable_ts_recv, "n_unreliable_ts_recv")
        if (buy + sell + unknown != volume or late_v > volume
                or late_n + unreliable > count or count > volume
                or late_n > late_v):
            raise ValueError("Inconsistent bucket counts or volumes")
        # Decimal(int) is exact and independent of the ambient decimal context.
        return (start, end, self.open, self.high, self.low, self.close,
                volume, count, vwap, Decimal(self.numerator), buy, sell,
                unknown, self.max_ts_recv, late_n, late_v, unreliable)


def _column(batch: pa.RecordBatch, name: str) -> pa.Array:
    return batch.column(batch.schema.get_field_index(name))


def _validate_batch(batch: pa.RecordBatch) -> None:
    if not isinstance(batch, pa.RecordBatch):
        raise TypeError("Expected an Arrow RecordBatch")
    if not batch.schema.equals(TRADES_SCHEMA, check_metadata=False):
        raise ValueError("Source schema does not match Trades Only V1")
    # Validate required columns even when not needed by the aggregation;
    # invalid rows outside the target day must not escape structural checks.
    for field_, array in zip(batch.schema, batch.columns):
        if array.null_count:
            raise ValueError(f"Null in required tape field {field_.name}")


def _count_volume(sizes: np.ndarray, mask: np.ndarray | None = None) -> CountVolume:
    if len(sizes) > _MAX_BLOCK_ROWS:
        raise ValueError("Internal quantity summation block exceeds safe bound")
    selected = sizes if mask is None else sizes[mask]
    return CountVolume(len(selected), int(selected.sum(dtype=np.uint64)))


def _side_codes(batch: pa.RecordBatch) -> np.ndarray:
    """Decode logical dictionary values, never provider-local dictionary codes."""
    values = _column(batch, "side").dictionary_decode()
    if values.null_count:
        raise ValueError("Logical null in required tape side")
    buy = pc.equal(values, Side.BID).to_numpy(zero_copy_only=False)
    sell = pc.equal(values, Side.ASK).to_numpy(zero_copy_only=False)
    unknown = pc.equal(values, Side.NONE).to_numpy(zero_copy_only=False)
    if not np.all(buy | sell | unknown):
        # The normative side domain is BID/ASK/NONE. Do not silently coerce
        # other labels or drop their volume to make the accounting pass.
        raise ValueError("Noncanonical side in Trades Only source")
    return buy.astype(np.uint8) + 2 * sell.astype(np.uint8)


def _consume_block(
    batch: pa.RecordBatch, *, day_start: int, day_end: int, width: int,
    source_ordinal: int, is_capture_clock: bool, buckets: dict[int, _Bucket],
    stats: _Statistics, previous_row: int | None, mbo_rows: int | None,
) -> int | None:
    if not batch.num_rows:
        return previous_row
    event = _column(batch, "ts_event").to_numpy(zero_copy_only=True)
    recv = _column(batch, "ts_recv").to_numpy(zero_copy_only=True)
    prices = _column(batch, "price").to_numpy(zero_copy_only=True)
    sizes = _column(batch, "size").to_numpy(zero_copy_only=True)
    flags = _column(batch, "flags").to_numpy(zero_copy_only=True)
    indices = _column(batch, "source_row_index").to_numpy(zero_copy_only=True)
    sides = _side_codes(batch)

    # Tape ordering is the physical MBO ordinal, not timestamp monotonicity.
    if ((previous_row is not None and int(indices[0]) <= previous_row)
            or np.any(indices[1:] <= indices[:-1])):
        raise ValueError("Tape source_row_index must be strictly increasing")
    if mbo_rows is not None and int(indices[-1]) >= mbo_rows:
        raise ValueError("Tape source_row_index exceeds upstream MBO row count")
    if np.any(event >= np.uint64(_LAST_COMPLETE_DAY_END)):
        raise OverflowError("Event UTC day has an unrepresentable exclusive end")

    stats.scanned += _count_volume(sizes)
    target = (event >= np.uint64(day_start)) & (event < np.uint64(day_end))
    stats.target += _count_volume(sizes, target)
    undefined = prices == UNDEF_PRICE
    zero_size = sizes == 0
    snapshot = (flags & int(Flags.F_SNAPSHOT)) != 0
    excluded = target & (undefined | zero_size | snapshot)
    eligible = target & ~excluded
    stats.excluded += _count_volume(sizes, excluded)
    stats.eligible += _count_volume(sizes, eligible)
    for reason, mask in zip(EXCLUSION_REASONS, (undefined, zero_size, snapshot)):
        stats.by_reason[reason] += _count_volume(sizes, target & mask)

    # Bucket arithmetic and clock masks are vectorized on selected rows.
    # Subtract midnight before dividing, so native arithmetic cannot overflow.
    selected = np.flatnonzero(eligible)
    if len(selected):
        bucket_ids = (event[selected] - np.uint64(day_start)) // np.uint64(width)
        ends = np.uint64(day_start) + (bucket_ids + np.uint64(1)) * np.uint64(width)
        reliable = ((recv[selected] != 0) & (recv[selected] >= event[selected])
                    & ((flags[selected] & int(Flags.F_BAD_TS_RECV)) == 0))
        if not is_capture_clock:
            reliable.fill(False)
        late = reliable & (recv[selected] >= ends)

        for pos, index, good_clock, late_clock in zip(bucket_ids, selected, reliable, late):
            bucket_id = int(pos)
            key = (int(event[index]), source_ordinal, int(indices[index]))
            price, size = int(prices[index]), int(sizes[index])
            bucket = buckets.get(bucket_id)
            if bucket is None:
                bucket = _Bucket(key, key, price, price, price, price)
                buckets[bucket_id] = bucket
            bucket.add(key, price, size, int(sides[index]), int(recv[index]),
                       bool(good_clock), bool(late_clock))
    return int(indices[-1])


def aggregate_ohlcv(
    contract: str, utc_date: DateLike, interval: IntervalLike,
    sources: Iterable[TradeBatchSource],
) -> AggregationResult:
    """Aggregate one contract, UTC day and interval from explicit dependencies.

    Consume one batch at a time; keep at most 86400 sparse bucket states.
    No global print sort, float arithmetic, implicit deduplication or writes.
    Full tape batches are checked for structural errors. The caller must
    exhaust the result successfully and independently verify dependency
    coverage before any publication; an explicit empty tape is valid, an
    absent dependency set is not. Any exception discards local state.
    """
    product = product_from_contract(contract)
    cfg = product_config(product)
    day = parse_date(utc_date)
    day_start = (day - _EPOCH).days * NS_PER_DAY
    day_end = day_start + NS_PER_DAY
    _uint64(day_start, "UTC day start")
    _uint64(day_end, "UTC day end")
    width = parse_interval(interval).ns
    is_capture_clock = cfg["provider"] == "databento"
    buckets: dict[int, _Bucket] = {}
    stats = _Statistics()
    seen: set[date] = set()

    for source in sources:
        if source.contract != contract:
            raise ValueError("Cannot mix contracts in OHLCV aggregation")
        physical_day = parse_date(source.physical_date)
        if physical_day in seen:
            raise ValueError("Duplicate physical Trades Only dependency")
        seen.add(physical_day)
        declared = _uint64(source.row_count, "tape row count")
        mbo_rows = source.mbo_row_count
        if mbo_rows is not None and declared > _uint64(mbo_rows, "MBO row count"):
            raise ValueError("Tape row count exceeds upstream MBO row count")
        read = 0
        previous_row = None
        for batch in source.batches:
            _validate_batch(batch)
            read += batch.num_rows
            if read > declared:
                raise ValueError("Read more tape rows than declared in footer")
            for offset in range(0, batch.num_rows, _MAX_BLOCK_ROWS):
                previous_row = _consume_block(
                    batch.slice(offset, _MAX_BLOCK_ROWS), day_start=day_start,
                    day_end=day_end, width=width, source_ordinal=physical_day.toordinal(),
                    is_capture_clock=is_capture_clock, buckets=buckets, stats=stats,
                    previous_row=previous_row, mbo_rows=mbo_rows,
                )
        if read != declared:
            raise ValueError(f"Tape row count mismatch: read {read}, expected {declared}")

    if not seen:
        raise ValueError("Explicit source dependencies required, including empty tapes")

    # Sort at most one day's sparse bucket keys, not individual prints.
    columns = [[] for _ in OHLCV_SCHEMA]
    bars_total = CountVolume()
    late = CountVolume()
    unreliable = 0
    for pos in sorted(buckets):
        start = day_start + pos * width
        bucket = buckets[pos]
        row = bucket.finish(start, start + width)
        for column, value in zip(columns, row):
            column.append(value)
        bars_total += CountVolume(bucket.n_trades, bucket.volume)
        late += CountVolume(bucket.n_late_trades, bucket.late_volume)
        unreliable += bucket.n_unreliable_ts_recv
    if (stats.target != stats.eligible + stats.excluded
            or bars_total != stats.eligible
            or stats.target.count > stats.scanned.count
            or stats.target.volume > stats.scanned.volume):
        raise ValueError("OHLCV population reconciliation failed")

    table = pa.Table.from_arrays(
        [pa.array(values, type=field_.type)
         for values, field_ in zip(columns, OHLCV_SCHEMA)], schema=OHLCV_SCHEMA)
    return AggregationResult(table, AggregationStatistics(
        scanned=stats.scanned, target=stats.target, eligible=stats.eligible,
        excluded=stats.excluded, by_reason=tuple(stats.by_reason.items()),
        late=late, n_unreliable_ts_recv=unreliable, source_count=len(seen)))
