"""Independent bounded-memory comparison of MBO and staged Trades Only V1.

The source projection uses a boolean filter and pre-filter absolute ordinals,
not the generator's selected-index/take implementation. Both streams are
fully consumed; dictionaries are compared by logical values.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Mapping

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from DestinyResearch.data.common.atomic import close_preserving_error
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.paths import product_config, product_from_contract
from ingestion.schema import NORMALIZED_MBO_SCHEMA


class TradesIntegrityError(ValueError):
    """Tape cannot be certified or published."""


class SourceIntegrityError(TradesIntegrityError):
    """Source event decoding or source invariants failed during reconciliation."""


def _checked_source_batches(source, *, contract, batch_size):
    """Distinguish source failures from tape defects for the planner."""
    try:
        yield from _expected_batches(source, contract=contract, batch_size=batch_size)
    except (OSError, pa.ArrowException, ValueError, OverflowError) as exc:
        raise SourceIntegrityError(f"Source validation failed: {exc}") from exc


# Explicit independent projection; a shared change to the extractor's field
# list must not automatically change the validation selection.
_FIELDS = (
    "ts_event", "ts_recv", "price", "size", "side", "order_id", "flags",
    "norm_flags", "sequence", "subsequence", "publisher_id", "instrument_id",
)
_MAX_UINT64 = (1 << 64) - 1
_VOLUME_BLOCK = 1_000_000
_REQUIRED_METADATA = frozenset({
    "destiny.dataset", "destiny.schema_version", "destiny.contract_version",
    "destiny.source.dataset", "destiny.source.path", "destiny.source.sha256",
    "destiny.source.size_bytes", "destiny.source.mtime_ns", "destiny.source.row_count",
    "destiny.generator.version", "destiny.generator.git_commit",
    "destiny.generated_at_utc", "destiny.trade_count", "destiny.trade_volume",
})


@dataclass(frozen=True, slots=True)
class ValidationResult:
    trade_count: int
    trade_volume: int


def _logical(array: pa.Array) -> pa.Array:
    return array.dictionary_decode() if pa.types.is_dictionary(array.type) else array


def _column(batch: pa.RecordBatch, name: str) -> pa.Array:
    return batch.column(batch.schema.get_field_index(name))


def _required_values(batch: pa.RecordBatch) -> None:
    for field, column in zip(batch.schema, batch.columns):
        if column.null_count or (
            pa.types.is_dictionary(column.type) and column.dictionary.null_count
            and column.dictionary_decode().null_count
        ):
            raise TradesIntegrityError(f"Null in required field {field.name}")


def _expected_batches(source: pq.ParquetFile, *, contract: str,
                      batch_size: int) -> Iterator[pa.RecordBatch]:
    if not source.schema_arrow.equals(NORMALIZED_MBO_SCHEMA, check_metadata=False):
        raise TradesIntegrityError("MBO source schema mismatch during validation")
    product = product_from_contract(contract)
    cfg = product_config(product)
    identities = {"venue": cfg["exchange"], "product": product, "contract": contract}
    total = source.metadata.num_rows
    if not 0 <= total <= _MAX_UINT64:
        raise TradesIntegrityError("Invalid source footer row count")
    offset = 0

    for batch in source.iter_batches(batch_size=batch_size, use_threads=False):
        if not batch.schema.equals(NORMALIZED_MBO_SCHEMA, check_metadata=False):
            raise TradesIntegrityError("MBO batch schema mismatch during validation")
        _required_values(batch)
        n = batch.num_rows
        if offset + n > total or offset + n > _MAX_UINT64:
            raise TradesIntegrityError("Invalid source row count during validation")
        if not n:
            continue
        for field, expected in identities.items():
            values = _logical(_column(batch, field))
            if pc.all(pc.equal(values, expected)).as_py() is not True:
                raise TradesIntegrityError(f"Source identity mismatch: {field}")

        # Construct absolute ordinals before applying the independent mask.
        mask = pc.equal(_logical(_column(batch, "action")), "TRADE")
        absolute = pa.array(np.arange(n, dtype=np.uint64) + np.uint64(offset))
        offset += n
        indices = pc.filter(absolute, mask)
        if len(indices):
            arrays = [pc.filter(_column(batch, field), mask) for field in _FIELDS]
            yield pa.RecordBatch.from_arrays([*arrays, indices], schema=TRADES_SCHEMA)
    if offset != total:
        raise TradesIntegrityError("Source footer row count mismatch during validation")


def _actual_batches(staged: pq.ParquetFile, batch_size: int) -> Iterator[pa.RecordBatch]:
    for batch in staged.iter_batches(batch_size=batch_size, use_threads=False):
        if not batch.schema.equals(TRADES_SCHEMA, check_metadata=False):
            raise TradesIntegrityError("Staged batch schema mismatch")
        _required_values(batch)
        if batch.num_rows:
            yield batch


def _volume(sizes: pa.Array) -> int:
    # Each native uint64 sum is bounded by 1e6 * UINT32_MAX.
    total = 0
    for start in range(0, len(sizes), _VOLUME_BLOCK):
        total += pc.sum(pc.cast(sizes.slice(start, _VOLUME_BLOCK), pa.uint64())).as_py()
    return total


def _compare_streams(expected: Iterator[pa.RecordBatch],
                     actual: Iterator[pa.RecordBatch]) -> ValidationResult:
    left = next(expected, None)
    right = next(actual, None)
    li = ri = compared = volume = 0
    while left is not None and right is not None:
        n = min(left.num_rows - li, right.num_rows - ri)
        if n <= 0:
            raise TradesIntegrityError("Unexpected empty comparison batch")
        for field in TRADES_SCHEMA.names:
            a = _logical(_column(left, field).slice(li, n))
            b = _logical(_column(right, field).slice(ri, n))
            if not a.equals(b):
                unequal = pc.indices_nonzero(pc.invert(pc.equal(a, b)))
                i = unequal[0].as_py() if len(unequal) else 0
                source_index = _column(left, "source_row_index")[li + i].as_py()
                raise TradesIntegrityError(
                    f"Trade content mismatch: field={field}, tape_row={compared + i}, "
                    f"source_row_index={source_index}"
                )
        volume += _volume(_column(right, "size").slice(ri, n))
        compared += n
        if volume > _MAX_UINT64 or compared > _MAX_UINT64:
            raise TradesIntegrityError("Trade count or volume exceeds uint64")
        li += n
        ri += n
        if li == left.num_rows:
            left = next(expected, None)
            li = 0
        if ri == right.num_rows:
            right = next(actual, None)
            ri = 0
    if left is not None or right is not None:
        raise TradesIntegrityError(f"Trade cardinality mismatch after {compared} rows")
    return ValidationResult(compared, volume)


def validate_staged_trades(
    source: pq.ParquetFile,
    staged_path: Path,
    *,
    contract: str,
    expected_metadata: Mapping[str, str],
    expected_count: int,
    expected_volume: int,
    batch_size: int,
) -> ValidationResult:
    """Re-read the completed file and reconcile every retained value and row.

    The caller owns the source handle. No output is published by this function.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if set(expected_metadata) != _REQUIRED_METADATA:
        raise TradesIntegrityError("Expected lineage metadata does not match V1 contract")
    with close_preserving_error(pq.ParquetFile(
        staged_path, page_checksum_verification=True
    )) as staged:
        if not staged.schema_arrow.equals(TRADES_SCHEMA, check_metadata=False):
            raise TradesIntegrityError("Staged Trades Only schema mismatch")
        if staged.metadata.num_rows != expected_count:
            raise TradesIntegrityError("Staged footer trade count mismatch")
        actual_metadata = staged.metadata.metadata or {}
        # Require the exact Destiny namespace, retaining the Arrow schema entry.
        observed = {k: v for k, v in actual_metadata.items() if k.startswith(b"destiny.")}
        required = {k.encode("utf-8"): v.encode("utf-8") for k, v in expected_metadata.items()}
        if observed != required or b"ARROW:schema" not in actual_metadata:
            raise TradesIntegrityError("Staged lineage metadata mismatch")
        if (expected_metadata.get("destiny.trade_count") != str(expected_count) or
                expected_metadata.get("destiny.trade_volume") != str(expected_volume) or
                expected_metadata.get("destiny.source.row_count") != str(source.metadata.num_rows)):
            raise TradesIntegrityError("Inconsistent expected reconciliation metadata")

        result = _compare_streams(
            _checked_source_batches(source, contract=contract, batch_size=batch_size),
            _actual_batches(staged, batch_size),
        )
        if (result.trade_count, result.trade_volume) != (expected_count, expected_volume):
            raise TradesIntegrityError("Independent count/volume reconciliation mismatch")
        return result
