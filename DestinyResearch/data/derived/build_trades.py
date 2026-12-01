"""Single-partition MBO -> Trades Only generator.

RD.5.A.1-A.3 establish the interface, path resolution, streaming extraction
and lineage. Failure-atomic publication must be implemented and qualified
before the build entry point can generate any files.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date as Date
from pathlib import Path
from typing import BinaryIO, Iterable, Iterator, Mapping

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from DestinyResearch.data.common.lineage import SourceFingerprint, fingerprint_source
from DestinyResearch.data.derived.metadata import TradeStatistics
from DestinyResearch.data.paths import (
    DateLike, RootLike, parse_date, partition_path, product_config,
    product_from_contract, trades_partition_path,
)
from DestinyResearch.data.derived.schemas import TRADE_SOURCE_FIELDS, TRADES_SCHEMA
from ingestion.schema import Action, NORMALIZED_MBO_SCHEMA


DEFAULT_BATCH_SIZE = 100_000
DEFAULT_COMPRESSION = "zstd"
_UINT64_MAX = (1 << 64) - 1


def _check_source_schema(schema: pa.Schema) -> None:
    """Reject structural drift, including field order and nullability."""
    if not schema.equals(NORMALIZED_MBO_SCHEMA, check_metadata=False):
        raise ValueError("MBO source schema does not match NORMALIZED_MBO_SCHEMA")


def _logical_array(batch: pa.RecordBatch, name: str) -> pa.Array:
    """Decode dictionary values, not their provider-/batch-local indices."""
    arr = batch.column(batch.schema.get_field_index(name))
    return arr.dictionary_decode() if pa.types.is_dictionary(arr.type) else arr


def _validate_source_batch(batch: pa.RecordBatch, identity: Mapping[str, str]) -> pa.Array:
    """Validate all source rows and return the logical action column.

    Required-field nulls on non-TRADE rows are also structural errors.
    A dictionary can contain a null value referenced by a non-null index;
    checking only the index validity bitmap would miss that logical null.
    """
    _check_source_schema(batch.schema)
    for field, arr in zip(batch.schema, batch.columns):
        if arr.null_count:
            raise ValueError(f"Null in required MBO field {field.name}")
        if pa.types.is_dictionary(arr.type) and arr.dictionary.null_count:
            if arr.dictionary_decode().null_count:
                raise ValueError(f"Logical null in required MBO field {field.name}")

    # Empty batches have no row values to compare; path identity is validated
    # by the partition resolver, and the schema is still checked above.
    if batch.num_rows:
        for name, expected in identity.items():
            logical = _logical_array(batch, name)
            if pc.all(pc.equal(logical, pa.scalar(expected, type=logical.type))).as_py() is not True:
                raise ValueError(f"MBO partition identity mismatch: {name} != {expected!r}")

    return _logical_array(batch, "action")


def _extract_trade_batches(
    batches: Iterable[pa.RecordBatch],
    *,
    contract: str,
    source_row_count: int,
) -> Iterator[pa.RecordBatch]:
    """Project ordered TRADE rows from an iterable of canonical MBO batches.

    The caller must exhaust the iterator before trusting row reconciliation.
    No writes, sorting, deduplication, flag filtering or LOB state are involved.
    Batches with no trades still advance the absolute source-row offset.
    """
    product = product_from_contract(contract)
    cfg = product_config(product)
    identity = {"venue": cfg["exchange"], "product": product, "contract": contract}
    if type(source_row_count) is not int or not 0 <= source_row_count <= _UINT64_MAX + 1:
        raise ValueError("Invalid source row count for uint64 row indices")

    offset = 0
    for batch in batches:
        actions = _validate_source_batch(batch, identity)
        end = offset + batch.num_rows
        if end > source_row_count:
            raise ValueError("Read more MBO rows than declared in source footer")

        # Compute the selected local indices once and reuse them for every
        # retained field. Do not build an index array for unselected events.
        mask = pc.equal(actions, pa.scalar(Action.TRADE, type=actions.type))
        indices = pc.indices_nonzero(mask)
        if len(indices):
            local = pc.cast(indices, pa.uint64(), safe=True)
            absolute = pc.add_checked(local, pa.scalar(offset, type=pa.uint64()))
            arrays = [
                pc.take(batch.column(batch.schema.get_field_index(name)), local)
                for name in TRADE_SOURCE_FIELDS
            ]
            projected = pa.RecordBatch.from_arrays(
                [*arrays, absolute], schema=TRADES_SCHEMA
            )
            # Advance by the number of source rows, not selected rows.
            offset = end
            yield projected
        else:
            offset = end

    if offset != source_row_count:
        raise ValueError(
            f"MBO row count mismatch: read {offset}, expected {source_row_count}"
        )


@contextmanager
def _open_trade_source(
    source_path: Path, *, data_root: Path,
) -> Iterator[tuple[BinaryIO, pq.ParquetFile, SourceFingerprint]]:
    """Hash and open Parquet on the same descriptor without reopening the path.

    The caller must check source stability after extraction/verification and
    immediately before publication, while this context is still open.
    No publication or source mutation takes place in this helper.
    """
    with source_path.open("rb") as source:
        fingerprint = fingerprint_source(source_path, source, data_root=data_root)
        parquet = pq.ParquetFile(source)
        try:
            _check_source_schema(parquet.schema_arrow)
            yield source, parquet, fingerprint
        finally:
            parquet.close()


def iter_trade_batches(
    parquet: pq.ParquetFile,
    *,
    contract: str,
    batch_size: int = DEFAULT_BATCH_SIZE,
    stats: TradeStatistics | None = None,
) -> Iterator[pa.RecordBatch]:
    """Read a canonical MBO file sequentially and yield Trades Only batches.

    The caller owns the open ParquetFile and must resolve/validate its physical
    partition path and keep the source immutable. All 16 source columns are
    required; no predicate pushdown is allowed before physical row indexing.
    The returned iterator may yield no batches for a valid empty/zero-trade file.
    Optional statistics are incremented before yielding each retained batch.
    They are partial until the iterator is exhausted without error; discard
    them on failure. Pass a fresh accumulator for each source partition.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    _check_source_schema(parquet.schema_arrow)
    for batch in _extract_trade_batches(
        parquet.iter_batches(
            batch_size=batch_size,
            columns=NORMALIZED_MBO_SCHEMA.names,
            use_threads=False,
        ),
        contract=contract,
        source_row_count=parquet.metadata.num_rows,
    ):
        if stats is not None:
            stats.update(batch)
        yield batch


@dataclass(frozen=True, slots=True)
class TradesBuildResult:
    """Metadata for a successfully validated and published partition.

    Counts and byte sizes are exact Python integers. Quality counters describe
    the retained canonical prints; peak RSS, when available, is process-level.
    No successful result is returned until publication completes.
    """

    contract: str
    partition_date: Date
    source_path: Path
    destination_path: Path
    source_row_count: int
    trade_count: int
    trade_volume: int
    source_sha256: str
    source_size_bytes: int
    source_mtime_ns: int
    output_size_bytes: int
    quality_counters: Mapping[str, int]
    elapsed_seconds: float
    peak_rss_bytes: int | None


def build_trades_partition(
    contract: str,
    date: DateLike,
    *,
    data_root: RootLike = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    compression: str = DEFAULT_COMPRESSION,
    overwrite: bool = False,
) -> TradesBuildResult:
    """Build one physical partition (interface reserved in RD.5.A.1).

    A complete implementation must reject missing/invalid sources, protect
    existing outputs unless overwrite is explicitly enabled, and validate a
    staged file before publication. This entry point is not exposed via dr.
    It currently fails closed without reading or writing any dataset.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if not isinstance(compression, str) or not compression.strip():
        raise ValueError("compression must be a nonempty codec name")
    if type(overwrite) is not bool:
        raise TypeError("overwrite must be a bool")

    day = parse_date(date)
    # Reuse the canonical path resolver; this step performs no filesystem I/O.
    partition_path("mbo", contract, day, data_root)
    trades_partition_path(contract, day, data_root)

    raise NotImplementedError(
        "RD.5.A.1-A.3 define the interface, extraction and lineage; "
        "validated publication is pending RD.5.A.4"
    )
