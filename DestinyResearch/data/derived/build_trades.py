"""Single-partition MBO -> Trades Only generator.

Sequential bounded-memory extraction, exact independent readback validation,
and same-filesystem atomic publication. Corpus orchestration belongs in RD.5.B.
Upstream normalization and concurrent destination writers must remain stopped.
"""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import date as Date, datetime, timezone
from pathlib import Path
import sys
import time
from typing import BinaryIO, Iterable, Iterator, Mapping

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from config import DATA_ROOT, REPO_ROOT
from DestinyResearch.data.common.atomic import (
    check_destination, check_partition_path, close_preserving_error,
    publish_staged, staged_file,
)
from DestinyResearch.data.common.lineage import (
    GeneratorIdentity, SourceFingerprint, SourceStat, SourceChangedError,
    assert_source_path_unchanged, assert_source_unchanged,
    fingerprint_source, resolve_git_identity,
)
from DestinyResearch.data.derived.metadata import (
    TRADES_GENERATOR_VERSION, TradeStatistics, trades_footer_metadata,
)
from DestinyResearch.data.derived.validation import validate_staged_trades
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
    if type(source_row_count) is not int or not 0 <= source_row_count <= _UINT64_MAX:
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
    timings: dict[str, float] | None = None,
) -> Iterator[tuple[BinaryIO, pq.ParquetFile, SourceFingerprint]]:
    """Hash and open Parquet on the same descriptor without reopening the path.

    The caller must check source stability after extraction/verification and
    before closing this context, and recheck the path after closure.
    No publication or source mutation takes place in this helper.
    """
    with close_preserving_error(source_path.open("rb")) as source:
        start = time.perf_counter()
        fingerprint = fingerprint_source(source_path, source, data_root=data_root)
        if timings is not None:
            timings["fingerprint_seconds"] = time.perf_counter() - start
        with close_preserving_error(pq.ParquetFile(
            source, page_checksum_verification=True,
        )) as parquet:
            _check_source_schema(parquet.schema_arrow)
            yield source, parquet, fingerprint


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
    fingerprint_seconds: float
    extraction_write_seconds: float
    validation_seconds: float
    elapsed_seconds: float
    peak_rss_bytes: int | None


def _peak_rss_bytes() -> int | None:
    """Process lifetime high-water RSS; Linux reports KiB, macOS bytes."""
    if not (sys.platform.startswith("linux") or sys.platform == "darwin"):
        return None
    try:
        import resource
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return int(rss if sys.platform == "darwin" else rss * 1024)
    except (ImportError, OSError, ValueError):
        return None


class BuildPreconditionError(RuntimeError):
    """An approved source/destination observation no longer holds."""


class GeneratorContextError(RuntimeError):
    """The qualified Git context cannot be established or has changed."""


def partition_snapshot(root: Path, path: Path) -> SourceStat | None:
    """Observe a canonical regular file, without following partition symlinks."""
    try:
        check_partition_path(root, path, allow_missing=False)
        return SourceStat.from_stat(path.lstat())
    except FileNotFoundError:
        return None


@dataclass(frozen=True, slots=True)
class BuildPreconditions:
    source: SourceStat
    destination: SourceStat | None
    source_sha256: str | None = None

    def check(self, root: Path, source: Path, destination: Path) -> None:
        try:
            if (partition_snapshot(root, source) != self.source
                    or partition_snapshot(root, destination) != self.destination):
                raise BuildPreconditionError("Approved partition snapshot changed")
        except (OSError, ValueError) as exc:
            raise BuildPreconditionError(f"Cannot recheck approved partition: {exc}") from exc


def _qualified_identity() -> GeneratorIdentity:
    try:
        return resolve_git_identity(REPO_ROOT, version=TRADES_GENERATOR_VERSION)
    except (RuntimeError, OSError, ValueError) as exc:
        raise GeneratorContextError(str(exc)) from exc


def build_trades_partition(
    contract: str,
    date: DateLike,
    *,
    data_root: RootLike = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    compression: str = DEFAULT_COMPRESSION,
    overwrite: bool = False,
    _expected: BuildPreconditions | None = None,
    _generator: GeneratorIdentity | None = None,
) -> TradesBuildResult:
    """Build and independently validate one physical partition.

    A clean Research checkout and immutable source are required. The canonical
    destination is untouched until all checks and handle closes succeed.
    Overwrite authorizes replacement only; it never bypasses validation.
    This entry point remains internal until the RD.5.B API integration.
    elapsed_seconds measures work through final prepublication checks, excluding
    the final rename. Empty valid sources produce a fully typed empty tape.
    Run from a fresh Python process in the checked-out Research environment;
    Git cannot establish the provenance of stale modules cached in a notebook.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if not isinstance(compression, str) or not compression.strip():
        raise ValueError("compression must be a nonempty codec name")
    if type(overwrite) is not bool:
        raise TypeError("overwrite must be a bool")

    started = time.perf_counter()
    day = parse_date(date)
    root = Path(data_root if data_root is not None else DATA_ROOT).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    source_path = partition_path("mbo", contract, day, root)
    destination = trades_partition_path(contract, day, root)
    if _expected is not None:
        if overwrite != (_expected.destination is not None):
            raise BuildPreconditionError("Overwrite authorization differs from approved snapshot")
        _expected.check(root, source_path, destination)
    check_partition_path(root, source_path, allow_missing=False)
    check_destination(root, destination, overwrite=overwrite)

    # The orchestrator resolves a run identity once. Standalone calls still
    # resolve their own identity; every publication checks the live checkout.
    generator = _generator if _generator is not None else _qualified_identity()
    stats = TradeStatistics()
    timings: dict[str, float] = {}

    # The staging context outlives every reader and writer, so any close
    # failure is still a prepublication failure and cleans the temporary file.
    with ExitStack() as staging:
        with _open_trade_source(source_path, data_root=root, timings=timings) as (
            source, parquet, fingerprint
        ):
            if _expected is not None:
                if fingerprint.stat != _expected.source or (
                    _expected.source_sha256 is not None
                    and fingerprint.sha256 != _expected.source_sha256
                ):
                    raise BuildPreconditionError("Source revision differs from approved plan")
                _expected.check(root, source_path, destination)
            source_rows = parquet.metadata.num_rows
            temporary = staging.enter_context(staged_file(
                root, destination, overwrite=overwrite,
            ))
            start_write = time.perf_counter()
            with close_preserving_error(pq.ParquetWriter(
                temporary, TRADES_SCHEMA, compression=compression,
                write_page_checksum=True,
            )) as writer:
                for batch in iter_trade_batches(
                    parquet, contract=contract, batch_size=batch_size, stats=stats
                ):
                    writer.write_batch(batch)
                metadata = trades_footer_metadata(
                    fingerprint, source_row_count=source_rows, generator=generator,
                    stats=stats, generated_at_utc=datetime.now(timezone.utc),
                )
                writer.add_key_value_metadata(metadata)
            write_seconds = time.perf_counter() - start_write
            assert_source_unchanged(source_path, source, fingerprint)

            start_validation = time.perf_counter()
            validate_staged_trades(
                parquet, temporary, contract=contract, expected_metadata=metadata,
                expected_count=stats.trade_count, expected_volume=stats.trade_volume,
                batch_size=batch_size,
            )
            validation_seconds = time.perf_counter() - start_validation
            assert_source_unchanged(source_path, source, fingerprint)
        # All handles are closed. Detect ordinary source-path changes since
        # extraction; this check does not replace the no-concurrent-writer rule.
        if _qualified_identity() != generator:
            raise GeneratorContextError("Generator Git identity changed during build")
        output_size = temporary.stat().st_size
        peak_rss = _peak_rss_bytes()
        check_partition_path(root, source_path, allow_missing=False)
        assert_source_path_unchanged(source_path, fingerprint)
        result = TradesBuildResult(
            contract=contract, partition_date=day, source_path=source_path,
            destination_path=destination, source_row_count=source_rows,
            trade_count=stats.trade_count, trade_volume=stats.trade_volume,
            source_sha256=fingerprint.sha256, source_size_bytes=fingerprint.stat.size_bytes,
            source_mtime_ns=fingerprint.stat.mtime_ns, output_size_bytes=output_size,
            quality_counters=dict(stats.quality_counters),
            fingerprint_seconds=timings["fingerprint_seconds"],
            extraction_write_seconds=write_seconds, validation_seconds=validation_seconds,
            elapsed_seconds=time.perf_counter() - started, peak_rss_bytes=peak_rss,
        )
        if _expected is not None:
            _expected.check(root, source_path, destination)
        publish_staged(root, temporary, destination, overwrite=overwrite)
        return result
