"""Single UTC-day OHLCV generation and failure-atomic publication.

Internal core entry point: dependency discovery/coverage, plan approval and
run-level auditing are RD.3.B responsibilities. The caller must provide the
complete explicit dependency set and keep upstream and other writers stopped.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
import time
from typing import Callable, Iterable, Iterator

import pyarrow.parquet as pq

from config import DATA_ROOT, REPO_ROOT
from DestinyResearch.data.common.atomic import (
    check_destination, check_partition_path, close_preserving_error,
    publish_staged, staged_file,
)
from DestinyResearch.data.common.lineage import (
    GeneratorIdentity, SourceFingerprint, SourceStat, SourceChangedError,
    assert_source_path_unchanged, assert_source_unchanged, fingerprint_source,
    resolve_git_identity,
)
from DestinyResearch.data.paths import (
    DateLike, RootLike, ohlcv_partition_path, parse_date, partition_path,
)
from .build_trades import (
    BuildPreconditionError, GeneratorContextError, _peak_rss_bytes, partition_snapshot,
)
from .intervals import IntervalLike, parse_interval
from .ohlcv_aggregation import AggregationStatistics, TradeBatchSource, aggregate_ohlcv
from .ohlcv_metadata import (
    OHLCV_GENERATOR_VERSION, TapeDependency, TapeSourceLineage,
    dependency_manifest, ohlcv_footer_metadata, tape_source_lineage,
)
from .ohlcv_validation import (
    OHLCVSourceIntegrityError, ValidationSource, validate_staged_ohlcv,
)
from .schemas import OHLCV_SCHEMA


DEFAULT_BATCH_SIZE = 100_000
DEFAULT_COMPRESSION = "zstd"


@dataclass(frozen=True, slots=True)
class OHLCVBuildResult:
    contract: str
    utc_date: date
    interval_ns: int
    destination_path: Path
    dependencies: tuple[TapeDependency, ...]
    dependencies_sha256: str
    revisions_sha256: str
    stats: AggregationStatistics
    bar_count: int
    input_size_bytes: int
    output_size_bytes: int
    fingerprint_seconds: float
    aggregation_seconds: float
    write_seconds: float
    validation_seconds: float
    elapsed_seconds: float
    peak_rss_bytes: int | None


@dataclass(frozen=True, slots=True)
class _Observation:
    path: Path
    fingerprint: SourceFingerprint
    lineage: TapeSourceLineage


def _qualified_identity() -> GeneratorIdentity:
    try:
        return resolve_git_identity(REPO_ROOT, version=OHLCV_GENERATOR_VERSION)
    except (RuntimeError, OSError, ValueError) as exc:
        raise GeneratorContextError(str(exc)) from exc


@contextmanager
def _open_tape(root: Path, path: Path, *, contract: str, day: date,
               expected: SourceStat, timings: list[float]):
    """Hash and read the same descriptor; close before any publication."""
    check_partition_path(root, path, allow_missing=False)
    with close_preserving_error(path.open("rb")) as handle:
        started = time.perf_counter()
        fingerprint = fingerprint_source(path, handle, data_root=root)
        timings[0] += time.perf_counter() - started
        if fingerprint.stat != expected:
            raise SourceChangedError(f"Tape changed since initial snapshot: {path}")
        with close_preserving_error(pq.ParquetFile(
            handle, page_checksum_verification=True
        )) as reader:
            lineage = tape_source_lineage(reader, fingerprint, contract=contract,
                                           physical_date=day)
            yield reader, _Observation(path, fingerprint, lineage)
            assert_source_unchanged(path, handle, fingerprint)
    # Detect ordinary path changes, including changes during resource close.
    check_partition_path(root, path, allow_missing=False)
    assert_source_path_unchanged(path, fingerprint)


def _source_dates(values: Iterable[DateLike]) -> tuple[date, ...]:
    if isinstance(values, (str, bytes)):
        raise TypeError("Pass an iterable of explicit physical source dates")
    days = tuple(parse_date(value) for value in values)
    if not days:
        raise ValueError("At least one explicit tape dependency is required")
    if len(set(days)) != len(days):
        raise ValueError("Duplicate physical tape dependency")
    return tuple(sorted(days))


def build_ohlcv_partition(
    contract: str, utc_date: DateLike, interval: IntervalLike, *,
    source_dates: Iterable[DateLike], data_root: RootLike = None,
    batch_size: int = DEFAULT_BATCH_SIZE, compression: str = DEFAULT_COMPRESSION,
    overwrite: bool = False,
    expected_dependencies: Iterable[TapeDependency] | None = None,
    _precondition: Callable[[], None] | None = None,
    _generator: GeneratorIdentity | None = None,
) -> OHLCVBuildResult:
    """Build and independently validate one OHLCV file from explicit tapes.

    No implicit discovery or assertion of global coverage. Do not call with
    a guessed adjacent-day list. The publication layer validates membership
    and target-date evidence, but RD.3.B must establish completeness and
    recheck discovery/approved plans. Run from a fresh clean Git process.
    Atomicity is per file under the immutable-source/single-writer discipline.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if type(overwrite) is not bool:
        raise TypeError("overwrite must be a bool")
    if not isinstance(compression, str) or not compression.strip():
        raise ValueError("compression must be a nonempty codec name")
    started = time.perf_counter()
    day = parse_date(utc_date)
    frequency = parse_interval(interval)
    days = _source_dates(source_dates)
    root = Path(data_root if data_root is not None else DATA_ROOT).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    destination = ohlcv_partition_path(contract, day, frequency, root)
    if _precondition is not None:
        _precondition()
    check_destination(root, destination, overwrite=overwrite)
    destination_before = partition_snapshot(root, destination)
    paths = {d: partition_path("trades", contract, d, root) for d in days}
    snapshots = {}
    for d, path in paths.items():
        check_partition_path(root, path, allow_missing=False)
        snapshots[d] = SourceStat.from_stat(path.lstat())
    approved = None if expected_dependencies is None else dependency_manifest(
        contract, expected_dependencies)
    if approved is not None and tuple(d.isoformat() for d in days) != tuple(
        dep.physical_date for dep in approved.dependencies
    ):
        raise BuildPreconditionError("Explicit source dates differ from approved dependencies")
    generator = _qualified_identity()
    if _generator is not None and generator != _generator:
        raise GeneratorContextError("Generator differs from approved run identity")
    timings = [0.0]
    observations: dict[date, _Observation] = {}

    def inputs() -> Iterator[TradeBatchSource]:
        for d in days:
            with _open_tape(root, paths[d], contract=contract, day=d,
                            expected=snapshots[d], timings=timings) as (reader, observed):
                observations[d] = observed
                lineage = observed.lineage
                yield TradeBatchSource(
                    contract, d, lineage.dependency.row_count,
                    reader.iter_batches(batch_size=batch_size, use_threads=False),
                    lineage.mbo_row_count,
                )

    start = time.perf_counter()
    with close_preserving_error(inputs()) as sources:
        aggregate = aggregate_ohlcv(contract, day, frequency, sources)
    aggregation_seconds = time.perf_counter() - start - timings[0]
    manifest = dependency_manifest(contract, (o.lineage.dependency for o in observations.values()))
    if approved is not None and manifest != approved:
        raise BuildPreconditionError("Source revisions differ from approved dependencies")
    if aggregate.stats.scanned.volume != sum(o.lineage.trade_volume for o in observations.values()):
        raise OHLCVSourceIntegrityError("Scanned tape volume differs from source footers")
    metadata = ohlcv_footer_metadata(
        contract=contract, utc_date=day, interval=frequency,
        dependencies=manifest.dependencies, generator=generator, stats=aggregate.stats,
        bar_count=aggregate.bars.num_rows, generated_at_utc=datetime.now(timezone.utc),
    )

    def reference_inputs() -> Iterator[ValidationSource]:
        # Reopen sequentially and rehash the actual bytes for the independent
        # pass. Never keep one open descriptor per dependency.
        for d in days:
            with _open_tape(root, paths[d], contract=contract, day=d,
                            expected=snapshots[d], timings=timings) as (reader, observed):
                if observed != observations[d]:
                    raise SourceChangedError("Tape changed between aggregation and validation")
                yield ValidationSource(observed.lineage, reader.iter_batches(
                    batch_size=batch_size, use_threads=False))

    with staged_file(root, destination, overwrite=overwrite) as temporary:
        start = time.perf_counter()
        with close_preserving_error(pq.ParquetWriter(
            temporary, OHLCV_SCHEMA, compression=compression, write_page_checksum=True
        )) as writer:
            for batch in aggregate.bars.to_batches(max_chunksize=batch_size):
                writer.write_batch(batch)
            writer.add_key_value_metadata(metadata)
        write_seconds = time.perf_counter() - start
        # Bind the validation result to the staged file revision, not just its path.
        staged_before = partition_snapshot(root, temporary)
        if staged_before is None:
            raise BuildPreconditionError("Staged OHLCV file disappeared before validation")

        # Do not keep the generated table alive during reference aggregation.
        bar_count = aggregate.bars.num_rows
        stats = aggregate.stats
        del aggregate
        start = time.perf_counter()
        before_hash = timings[0]
        with close_preserving_error(reference_inputs()) as sources:
            validate_staged_ohlcv(sources, temporary, contract=contract, utc_date=day,
                                   interval=frequency, expected_metadata=metadata,
                                   batch_size=batch_size)
        validation_seconds = time.perf_counter() - start - (timings[0] - before_hash)

        if _qualified_identity() != generator:
            raise GeneratorContextError("Generator Git identity changed during build")
        if _precondition is not None:
            # Recheck the approved dependency discovery after validation, not
            # merely the explicit source list captured by the core builder.
            _precondition()
        # Every reader/writer has closed successfully. Prepare metrics before
        # rename so metrics failures cannot masquerade as unpublished failures.
        output_size = temporary.stat().st_size
        peak_rss = _peak_rss_bytes()
        for d in days:
            check_partition_path(root, paths[d], allow_missing=False)
            assert_source_path_unchanged(paths[d], observations[d].fingerprint)
        if partition_snapshot(root, destination) != destination_before:
            raise BuildPreconditionError("Destination changed during OHLCV build")
        result = OHLCVBuildResult(
            contract, day, frequency.ns, destination, manifest.dependencies, manifest.sha256,
            manifest.revisions_sha256, stats, bar_count, sum(d.size_bytes for d in manifest.dependencies), output_size,
            timings[0], aggregation_seconds, write_seconds, validation_seconds,
            time.perf_counter() - started, peak_rss,
        )
        if partition_snapshot(root, temporary) != staged_before:
            raise BuildPreconditionError("Staged OHLCV file changed during or after validation")
        publish_staged(root, temporary, destination, overwrite=overwrite)
        return result
