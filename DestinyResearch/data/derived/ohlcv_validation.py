"""Independent exact readback validation for OHLCV V1 (RD.3.A.4).

The reference uses Python scalar predicates, absolute bucket keys, signed
arbitrary-precision sums and Fraction rounding. It never calls the production
aggregation engine or its bucket/rounding helpers. Memory is bounded by one
UTC day's occupied buckets and one input/readback batch.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Iterable, Mapping

import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.common.atomic import close_preserving_error
from DestinyResearch.data.paths import DateLike, parse_date, product_config, product_from_contract
from .intervals import IntervalLike, parse_interval
from .ohlcv_aggregation import AggregationStatistics, CountVolume
from .ohlcv_metadata import (
    OHLCVFooter, TapeSourceLineage, dependency_manifest, parse_ohlcv_metadata,
    read_ohlcv_footer,
)
from .schemas import OHLCV_SCHEMA, TRADES_SCHEMA


_DAY_NS = 86_400_000_000_000
_EPOCH = date(1970, 1, 1)
_UINT64_MAX = (1 << 64) - 1
_REASONS = ("undefined_price", "zero_size", "snapshot")


class OHLCVIntegrityError(ValueError):
    """Staged OHLCV cannot be certified or published."""


class OHLCVSourceIntegrityError(OHLCVIntegrityError):
    """Immediate source data or its declared coverage is inconsistent."""


@dataclass(frozen=True, slots=True)
class ValidationSource:
    lineage: TapeSourceLineage
    batches: Iterable[pa.RecordBatch]


@dataclass(slots=True)
class _ReferenceBar:
    # Pair ordering includes the physical date: all other identity fields
    # are identical within a contract. This is not inferred exchange order.
    first: tuple
    last: tuple
    high: int
    low: int
    numerator: int = 0
    count: int = 0
    buy: int = 0
    sell: int = 0
    unknown: int = 0
    recv_max: int = 0
    late_count: int = 0
    late_volume: int = 0
    unreliable: int = 0

    def observe(self, event, physical_day, index, price, quantity, side, recv,
                flags, end, capture):
        order = (event, physical_day, index, price)
        self.first = min(self.first, order)
        self.last = max(self.last, order)
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.count += 1
        self.numerator += price * quantity
        if side == "BID":
            self.buy += quantity
        elif side == "ASK":
            self.sell += quantity
        else:
            self.unknown += quantity
        self.recv_max = max(self.recv_max, recv)
        if not capture or recv == 0 or recv < event or flags & 0x08:
            self.unreliable += 1
        elif recv >= end:
            self.late_count += 1
            self.late_volume += quantity

    def row(self, start: int, width: int) -> dict:
        quantity = self.buy + self.sell + self.unknown
        if not (0 < quantity <= _UINT64_MAX and 0 < self.count <= _UINT64_MAX
                and abs(self.numerator) < 10**38):
            raise OHLCVIntegrityError("Reference bar exceeds physical numeric bounds")
        return {
            "ts_start": start, "ts_end": start + width,
            "open": self.first[3], "high": self.high, "low": self.low,
            "close": self.last[3], "volume": quantity, "n_trades": self.count,
            "vwap": round(Fraction(self.numerator, quantity)),
            "price_size_sum": Decimal(self.numerator),
            "buy_volume": self.buy, "sell_volume": self.sell,
            "unknown_volume": self.unknown, "max_ts_recv": self.recv_max,
            "n_late_trades": self.late_count, "late_volume": self.late_volume,
            "n_unreliable_ts_recv": self.unreliable,
        }


def _rows(batch: pa.RecordBatch):
    if not batch.schema.equals(TRADES_SCHEMA, check_metadata=False):
        raise OHLCVSourceIntegrityError("Reference source schema mismatch")
    for field, column in zip(batch.schema, batch.columns):
        if column.null_count or (
            pa.types.is_dictionary(column.type) and column.dictionary.null_count
            and column.dictionary_decode().null_count
        ):
            raise OHLCVSourceIntegrityError(f"Null in tape field {field.name}")
    # Project logical values only after checking every required field.
    # Python lists are bounded by the Parquet reader batch size.
    names = ("ts_event", "ts_recv", "price", "size", "side", "flags", "source_row_index")
    return zip(*(batch.column(batch.schema.get_field_index(name)).to_pylist()
                 for name in names))


def _reference(sources: Iterable[ValidationSource], footer: OHLCVFooter, *,
               allow_stat_only_revision: bool = False):
    day_start = (footer.utc_date - _EPOCH).days * _DAY_NS
    day_end = day_start + _DAY_NS
    width = footer.interval_ns
    capture = product_config(product_from_contract(footer.contract))["provider"] == "databento"
    bars: dict[int, _ReferenceBar] = {}
    totals = {name: [0, 0] for name in ("scanned", "target", "eligible", "excluded", *_REASONS)}
    dependencies = []
    seen = set()
    anchor = False

    def add(name, quantity):
        totals[name][0] += 1
        totals[name][1] += quantity

    for source in sources:
        lineage = source.lineage
        dep = lineage.dependency
        if dep.contract != footer.contract or dep.key in seen:
            raise OHLCVSourceIntegrityError("Unexpected or duplicate reference dependency")
        seen.add(dep.key)
        dependencies.append(dep)
        physical_day = dep.physical_date
        is_anchor = physical_day == footer.utc_date.isoformat()
        anchor |= is_anchor
        minimum = None
        maximum = None
        previous = -1
        n = volume = 0
        for batch in source.batches:
            for event, recv, price, quantity, side, flags, index in _rows(batch):
                if not previous < index < lineage.mbo_row_count:
                    raise OHLCVSourceIntegrityError("Invalid source_row_index in reference")
                previous = index
                if event // _DAY_NS * _DAY_NS + _DAY_NS > _UINT64_MAX:
                    raise OHLCVSourceIntegrityError("Unrepresentable source event UTC day")
                if side not in ("BID", "ASK", "NONE"):
                    raise OHLCVSourceIntegrityError("Noncanonical side in reference source")
                minimum = event if minimum is None else min(minimum, event)
                maximum = event if maximum is None else max(maximum, event)
                n += 1
                volume += quantity
                if n > dep.row_count:
                    raise OHLCVSourceIntegrityError("Reference exceeds tape footer row count")
                add("scanned", quantity)
                if event < day_start or event >= day_end:
                    continue
                add("target", quantity)
                excluded = False
                for reason, condition in (
                    ("undefined_price", price == 2**63 - 1),
                    ("zero_size", quantity == 0),
                    ("snapshot", bool(flags & 0x20)),
                ):
                    if condition:
                        add(reason, quantity)
                        excluded = True
                if excluded:
                    add("excluded", quantity)
                    continue
                add("eligible", quantity)
                start = event // width * width
                order = (event, physical_day, index, price)
                if start not in bars:
                    bars[start] = _ReferenceBar(order, order, price, price)
                bars[start].observe(event, physical_day, index, price, quantity,
                                    side, recv, flags, start + width, capture)

        if (n, volume) != (dep.row_count, lineage.trade_volume):
            raise OHLCVSourceIntegrityError("Tape count/volume differs from its own footer")
        # A conservative min/max overlap is sufficient for dependency
        # membership; actual target rows need not exist in every dependency.
        if not is_anchor and not (
            minimum is not None and minimum < day_end and maximum >= day_start
        ):
            raise OHLCVSourceIntegrityError("Tape is neither a date anchor nor an overlapping dependency")

    if not anchor and not totals["target"][0]:
        raise OHLCVSourceIntegrityError("Target date has no physical anchor or observed event")
    manifest = dependency_manifest(footer.contract, dependencies)
    # Existing immutable OHLCV footers retain the original stat observations.
    # Only read-only freshness verification may accept a stat-only change.
    matches = (manifest.revisions_sha256 == footer.manifest.revisions_sha256
               if allow_stat_only_revision else manifest == footer.manifest)
    if not matches:
        raise OHLCVSourceIntegrityError("Reference dependency manifest differs from staged lineage")

    stats = AggregationStatistics(
        scanned=CountVolume(*totals["scanned"]),
        target=CountVolume(*totals["target"]),
        eligible=CountVolume(*totals["eligible"]),
        excluded=CountVolume(*totals["excluded"]),
        by_reason=tuple((name, CountVolume(*totals[name])) for name in _REASONS),
        late=CountVolume(sum(b.late_count for b in bars.values()),
                         sum(b.late_volume for b in bars.values())),
        n_unreliable_ts_recv=sum(b.unreliable for b in bars.values()),
        source_count=len(dependencies),
    )
    if stats != footer.stats or len(bars) != footer.bar_count:
        raise OHLCVIntegrityError("Independent population/diagnostic reconciliation failed")
    return bars


def validate_staged_ohlcv(
    sources: Iterable[ValidationSource], staged_path: Path, *,
    contract: str, utc_date: DateLike, interval: IntervalLike,
    expected_metadata: Mapping[str, str], batch_size: int = 100_000,
    allow_stat_only_revision: bool = False,
) -> OHLCVFooter:
    """Compare every staged field to an independently reconstructed bar.

    The caller must establish complete dependency discovery separately and
    keep the source set immutable. Checksums are verified on reading pages.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    try:
        approved = parse_ohlcv_metadata(expected_metadata, contract=contract,
                                         utc_date=utc_date, interval=interval)
        with close_preserving_error(pq.ParquetFile(
            staged_path, page_checksum_verification=True
        )) as reader:
            footer = read_ohlcv_footer(reader.metadata, contract=contract,
                                       utc_date=utc_date, interval=interval)
            raw = reader.metadata.metadata or {}
            actual_metadata = {k.decode("utf-8"): v.decode("utf-8")
                               for k, v in raw.items() if k.startswith(b"destiny.")}
            if actual_metadata != dict(expected_metadata) or footer != approved:
                raise OHLCVIntegrityError("Staged metadata differs from approved metadata")

            # Exhaust the reference and the staged file; no sampled parity.
            try:
                bars = _reference(sources, footer, allow_stat_only_revision=allow_stat_only_revision)
            except OHLCVIntegrityError:
                raise
            except (OSError, pa.ArrowException, ValueError, OverflowError) as exc:
                raise OHLCVSourceIntegrityError(f"Reference source validation failed: {exc}") from exc
            ordered = iter(sorted(bars))
            n = 0
            for batch in reader.iter_batches(batch_size=batch_size, use_threads=False):
                if not batch.schema.equals(OHLCV_SCHEMA, check_metadata=False):
                    raise OHLCVIntegrityError("Staged batch schema mismatch")
                if any(column.null_count for column in batch.columns):
                    raise OHLCVIntegrityError("Null in staged required field")
                for actual in batch.to_pylist():
                    start = next(ordered, None)
                    if start is None:
                        raise OHLCVIntegrityError("Extra staged bar")
                    expected = bars[start].row(start, footer.interval_ns)
                    for name in OHLCV_SCHEMA.names:
                        if actual[name] != expected[name]:
                            raise OHLCVIntegrityError(
                                f"Exact bar mismatch at {start}: {name}"
                            )
                    n += 1
            if next(ordered, None) is not None or n != footer.bar_count:
                raise OHLCVIntegrityError("Missing staged bars")
        return footer
    except OHLCVIntegrityError:
        raise
    except (pa.ArrowInvalid, ValueError, OverflowError) as exc:
        raise OHLCVIntegrityError(f"Staged OHLCV validation failed: {exc}") from exc
