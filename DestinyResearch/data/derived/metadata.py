"""Trades Only V1 footer metadata and bounded integer quality aggregation."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import PurePosixPath
import re
from typing import Final

import pyarrow as pa
import pyarrow.compute as pc

from DestinyResearch.data.common.lineage import GeneratorIdentity, SourceFingerprint
from DestinyResearch.data.derived.schemas import (
    TRADES_CONTRACT_VERSION, TRADES_SCHEMA, TRADES_SCHEMA_VERSION,
)
from ingestion.schema import Flags, NormFlags, Side, UNDEF_PRICE


TRADES_GENERATOR_VERSION: Final[str] = "1.0.0"
UINT64_MAX: Final[int] = (1 << 64) - 1
# Even an all-maximum uint32 slice cannot overflow a uint64 sum.
_SUM_BLOCK_ROWS: Final[int] = 1_000_000
_SIDES = (Side.BID, Side.ASK, Side.NONE)


def _uint64(value: int, name: str) -> int:
    if type(value) is not int or not 0 <= value <= UINT64_MAX:
        raise OverflowError(f"{name} is outside uint64 range")
    return value


def _sum_sizes(sizes: pa.Array) -> int:
    """Aggregate integer quantities, with a bound on each native sum."""
    if sizes.type != pa.uint32() or sizes.null_count:
        raise ValueError("Expected non-null uint32 sizes")
    total = 0
    for start in range(0, len(sizes), _SUM_BLOCK_ROWS):
        block = sizes.slice(start, _SUM_BLOCK_ROWS)
        total += pc.sum(pc.cast(block, pa.uint64())).as_py()
    return _uint64(total, "trade volume")


def _count(mask: pa.Array) -> int:
    if mask.null_count:
        raise ValueError("Unexpected null in diagnostic mask")
    return pc.sum(pc.cast(mask, pa.uint64())).as_py() or 0


def _initial_counters() -> Counter[str]:
    keys = [f"side.{s}.{metric}" for s in (*_SIDES, "OTHER")
            for metric in ("count", "volume")]
    keys += [f"flags.{flag.name}" for flag in Flags]
    keys += [f"norm_flags.{flag.name}" for flag in NormFlags if flag.value]
    keys += ["flags.unknown_bits", "norm_flags.unknown_bits",
             "price.undefined", "price.zero", "price.negative", "size.zero",
             "ts_event.zero", "ts_recv.zero", "order_id.zero"]
    return Counter({key: 0 for key in keys})


@dataclass(slots=True)
class TradeStatistics:
    """Incremental exact counts and volume; no filtering or repair.

    Flag counts overlap. Unknown side values and reserved bits are recorded,
    not silently classified or discarded. Update only with validated tape
    batches; a failed update leaves the accumulated counters unchanged.
    """

    trade_count: int = 0
    trade_volume: int = 0
    quality_counters: Counter[str] = field(default_factory=_initial_counters)

    def update(self, batch: pa.RecordBatch) -> None:
        if not batch.schema.equals(TRADES_SCHEMA, check_metadata=False):
            raise ValueError("Statistics require the exact Trades Only schema")
        if any(col.null_count for col in batch.columns):
            raise ValueError("Null in required Trades Only field")
        if not batch.num_rows:
            return

        def col(name: str) -> pa.Array:
            return batch.column(batch.schema.get_field_index(name))

        sizes = col("size")
        sides = col("side").dictionary_decode()
        if sides.null_count:
            raise ValueError("Logical null in required side")
        count = _uint64(self.trade_count + batch.num_rows, "trade count")
        volume = _uint64(self.trade_volume + _sum_sizes(sizes), "trade volume")
        delta = _initial_counters()
        recognized = 0
        recognized_volume = 0
        for side in _SIDES:
            mask = pc.equal(sides, pa.scalar(side, type=sides.type))
            n = _count(mask)
            v = _sum_sizes(pc.filter(sizes, mask))
            delta[f"side.{side}.count"] = n
            delta[f"side.{side}.volume"] = v
            recognized += n
            recognized_volume += v
        delta["side.OTHER.count"] = batch.num_rows - recognized
        delta["side.OTHER.volume"] = volume - self.trade_volume - recognized_volume

        for name, enum, width in (("flags", Flags, 8), ("norm_flags", NormFlags, 16)):
            values = col(name)
            known = 0
            zero = pa.scalar(0, type=values.type)
            for flag in enum:
                if not flag.value:
                    continue
                known |= flag.value
                bits = pc.bit_wise_and(values, pa.scalar(flag.value, type=values.type))
                delta[f"{name}.{flag.name}"] = _count(pc.not_equal(bits, zero))
            unknown_mask = ((1 << width) - 1) & ~known
            bits = pc.bit_wise_and(values, pa.scalar(unknown_mask, type=values.type))
            delta[f"{name}.unknown_bits"] = _count(pc.not_equal(bits, zero))

        prices = col("price")
        delta["price.undefined"] = _count(pc.equal(prices, pa.scalar(UNDEF_PRICE, pa.int64())))
        delta["price.zero"] = _count(pc.equal(prices, pa.scalar(0, pa.int64())))
        delta["price.negative"] = _count(pc.less(prices, pa.scalar(0, pa.int64())))
        for name in ("size", "ts_event", "ts_recv", "order_id"):
            values = col(name)
            delta[f"{name}.zero"] = _count(pc.equal(values, pa.scalar(0, values.type)))

        # Commit only after every counter has passed the checked bound.
        updated = Counter({
            name: _uint64(self.quality_counters[name] + value, name)
            for name, value in delta.items()
        })
        self.trade_count = count
        self.trade_volume = volume
        self.quality_counters = updated


def trades_footer_metadata(
    source: SourceFingerprint,
    *,
    source_row_count: int,
    generator: GeneratorIdentity,
    stats: TradeStatistics,
    generated_at_utc: datetime,
) -> dict[str, str]:
    """Encode the fourteen mandatory RD.1.B.3 keys, without event columns.

    Metadata is finalized after extraction. The writer must preserve the
    Arrow schema metadata and close before the staged footer is verified.
    """
    relative = PurePosixPath(source.relative_path)
    if (relative.is_absolute() or ".." in relative.parts or
            not relative.parts or relative.parts[0] != "normalized" or
            relative.as_posix() != source.relative_path):
        raise ValueError("Expected a portable normalized source path")
    if not re.fullmatch(r"[0-9a-f]{64}", source.sha256):
        raise ValueError("Expected lowercase source SHA-256")
    rows = _uint64(source_row_count, "source row count")
    count = _uint64(stats.trade_count, "trade count")
    volume = _uint64(stats.trade_volume, "trade volume")
    if count > rows or volume > count * ((1 << 32) - 1):
        raise ValueError("Inconsistent source/trade counts or volume")
    if (generated_at_utc.tzinfo is None or
            generated_at_utc.utcoffset() != timedelta(0)):
        raise ValueError("Generation timestamp must have an explicit UTC offset")

    return {
        "destiny.dataset": "trades",
        "destiny.schema_version": TRADES_SCHEMA_VERSION,
        "destiny.contract_version": TRADES_CONTRACT_VERSION,
        "destiny.source.dataset": "mbo",
        "destiny.source.path": source.relative_path,
        "destiny.source.sha256": source.sha256,
        "destiny.source.size_bytes": str(_uint64(source.stat.size_bytes, "source size")),
        "destiny.source.mtime_ns": str(source.stat.mtime_ns),
        "destiny.source.row_count": str(rows),
        "destiny.generator.version": generator.version,
        "destiny.generator.git_commit": generator.git_commit,
        "destiny.generated_at_utc": generated_at_utc.astimezone(timezone.utc).isoformat(),
        "destiny.trade_count": str(count),
        "destiny.trade_volume": str(volume),
    }
