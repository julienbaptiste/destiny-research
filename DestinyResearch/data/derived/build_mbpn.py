"""RD.2.A single-partition staging and independent structural validation.

This internal entry point is not an approved generation-plan API. RD.2.B
adds operational preconditions, freshness and the public registry integration.
"""
from __future__ import annotations

from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from config import DATA_ROOT, REPO_ROOT
from DestinyResearch.data.common.atomic import (
    check_destination, check_partition_path, close_preserving_error,
    publish_staged, staged_file,
)
from DestinyResearch.data.common.lineage import (
    assert_source_path_unchanged, assert_source_unchanged,
    fingerprint_source, resolve_git_identity,
)
from DestinyResearch.data.paths import mbpn_partition_path, parse_date, partition_path
from DestinyResearch.data.derived.build_trades import (
    BuildPreconditionError, BuildPreconditions, _peak_rss_bytes,
)
from DestinyResearch.data.derived.mbpn_core import (
    SCHEMA_VERSION, CONTRACT_VERSION, GENERATOR_VERSION,
    ReplayStats, check_depth, iter_mbpn_batches, mbpn_schema,
)
from ingestion.schema import Action, Flags, NormFlags, Side, FIXED_PRICE_SCALE


@dataclass(frozen=True)
class MBPNBuildResult:
    source_path: Path
    destination_path: Path
    depth: int
    source_rows: int
    snapshots: int
    source_sha256: str
    output_size_bytes: int
    quality_counters: dict[str, int]
    elapsed_seconds: float
    source_size_bytes: int
    peak_rss_bytes: int | None


def _identity():
    return resolve_git_identity(REPO_ROOT, version=GENERATOR_VERSION)


def _metadata(fingerprint, generator, depth, stats):
    return {
        "destiny.dataset": "mbpn",
        "destiny.depth": str(depth),
        "destiny.schema_version": SCHEMA_VERSION,
        "destiny.contract_version": CONTRACT_VERSION,
        "destiny.generator.version": generator.version,
        "destiny.generator.git_commit": generator.git_commit,
        "destiny.generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "destiny.source.dataset": "mbo",
        "destiny.source.path": fingerprint.relative_path,
        "destiny.source.sha256": fingerprint.sha256,
        "destiny.source.size_bytes": str(fingerprint.stat.size_bytes),
        "destiny.source.mtime_ns": str(fingerprint.stat.mtime_ns),
        "destiny.source.row_count": str(stats.source_rows),
        "destiny.snapshot_count": str(stats.snapshots),
        "destiny.quality_counters": json.dumps(stats.counters(), sort_keys=True,
                                              separators=(",", ":")),
    }


def _require(condition, detail):
    if not condition:
        raise ValueError(f"Staged MBP-N validation: {detail}")


def _any(mask):
    return bool(pc.any(pc.fill_null(mask, False)).as_py())


def _check_levels(batch, depth, counters):
    """Vectorized structural checks, separate from the production extractor."""
    for side in ("bid", "ask"):
        previous = None
        restricted = batch.column(f"{side}_depth_limited")
        counters[f"{side}_depth_limited_snapshots"] += pc.sum(
            pc.cast(restricted, pa.uint64())).as_py() or 0
        for rank in range(depth):
            px, sz, ct = (batch.column(f"{side}_{kind}_{rank:02d}")
                          for kind in ("px", "sz", "ct"))
            present = pc.is_valid(px)
            _require(not _any(pc.not_equal(present, pc.is_valid(sz))) and
                     not _any(pc.not_equal(present, pc.is_valid(ct))),
                     "inconsistent null triplet")
            _require(not _any(pc.invert(pc.is_finite(px))) and
                     not _any(pc.equal(sz, 0)), "invalid price or zero size")
            _require(not _any(pc.and_(pc.equal(ct, 0), pc.invert(restricted))),
                     "synthetic count without depth restriction")
            if previous is not None:
                _require(not _any(pc.and_(pc.is_null(previous), present)),
                         "gap in occupied ranks")
                compare = pc.greater_equal if side == "bid" else pc.less_equal
                _require(not _any(compare(px, previous)), "unordered/duplicate levels")
            previous = px


def _expected_prefix(source, counters, batch_size):
    """Independent source-population check: no use of Market or replay stats."""
    names = ("ts_event", "ts_recv", "action", "side", "price", "flags",
             "sequence", "subsequence", "instrument_id", "publisher_id", "norm_flags")
    mask_last, mask_snap, mask_tob = map(int, (Flags.F_LAST, Flags.F_SNAPSHOT, Flags.F_TOB))
    eligible_actions = {"ADD", "CANCEL", "MODIFY", "CLEAR", "TRADE", "FILL"}
    limitations = {}
    group_actions = set()
    group_flags = group_norm = 0
    index = -1
    for batch in source.iter_batches(batch_size=batch_size, columns=list(names)):
        for t, recv, action, side, price, flags, seq, subseq, iid, pid, norm in zip(
                *(batch.column(name).to_pylist() for name in names)):
            index += 1
            counters[f"action.{action}"] += 1
            if norm & int(NormFlags.N_VALIDATION_ANOMALY):
                counters["anomaly_rows"] += 1
            key = (iid, pid)
            if action == "CLEAR":
                limitations.pop(key, None)
            elif action in {"ADD", "CANCEL", "MODIFY"} and flags & mask_tob:
                limitations.setdefault(key, set()).add(side)
            group_flags |= flags
            group_norm |= norm
            if not flags & mask_snap:
                group_actions.add(action)
            if flags & mask_last:
                counters["terminal_groups"] += 1
                if flags & mask_snap:
                    counters["snapshot_only_groups"] += 1
                if group_norm & int(NormFlags.N_VALIDATION_ANOMALY):
                    counters["anomaly_groups"] += 1
                if not flags & mask_snap and eligible_actions.intersection(group_actions):
                    sides = limitations.get(key, ())
                    yield (t, recv, action, side, price / float(FIXED_PRICE_SCALE),
                           flags, seq, subseq, index, iid, pid, norm, group_flags,
                           group_norm, Side.BID in sides, Side.ASK in sides)
                group_actions.clear()
                group_flags = group_norm = 0


def validate_staged_mbpn(source, path, *, depth, metadata, stats, batch_size):
    """Check all staged rows, source terminal identities and exact footer counters.

    This verifies population and physical invariants, not independent book
    correctness. The latter is a separate synthetic and real replay gate.
    """
    schema = mbpn_schema(depth)
    expected_counts = Counter()
    seen = 0
    expected = _expected_prefix(source, expected_counts, batch_size)
    with close_preserving_error(pq.ParquetFile(path, page_checksum_verification=True)) as output:
        _require(output.schema_arrow.equals(schema, check_metadata=False), "schema mismatch")
        footer = output.metadata.metadata or {}
        _require(all(footer.get(k.encode()) == v.encode() for k, v in metadata.items()),
                 "footer metadata mismatch")
        _require(output.metadata.num_rows == stats.snapshots, "footer row count mismatch")
        for batch in output.iter_batches(batch_size=batch_size):
            _require(all(not batch.column(i).null_count for i in range(16)),
                     "null prefix field")
            _check_levels(batch, depth, expected_counts)
            actual = zip(*(batch.column(i).to_pylist() for i in range(16)))
            for row in actual:
                _require(row == next(expected, None), f"terminal provenance mismatch at {seen}")
                seen += 1
        _require(next(expected, None) is None and seen == stats.snapshots,
                 "missing or extra snapshots")
    # Advancing the expected iterator to exhaustion also counts trailing
    # non-emitting groups and empty sources.
    for name in (*[f"action.{a}" for a in ("ADD", "CANCEL", "MODIFY", "CLEAR",
                                          "TRADE", "FILL", "NONE")],
                 "terminal_groups", "snapshot_only_groups", "anomaly_rows",
                 "anomaly_groups", "bid_depth_limited_snapshots", "ask_depth_limited_snapshots"):
        _require(expected_counts[name] == stats.counters()[name], f"counter mismatch: {name}")


def build_mbpn_partition(contract, date, depth, *, data_root=None, overwrite=False,
                         read_batch_size=100_000, write_batch_size=20_000,
                         _expected: BuildPreconditions | None = None, _generator=None):
    """Internal explicit one-key builder; no discovery, CLI or automatic generation."""
    check_depth(depth)
    if type(overwrite) is not bool:
        raise TypeError("overwrite must be bool")
    if any(type(n) is not int or n <= 0 for n in (read_batch_size, write_batch_size)):
        raise ValueError("Batch sizes must be positive integers")
    started = time.perf_counter()
    day = parse_date(date)
    root = Path(DATA_ROOT if data_root is None else data_root).resolve(strict=True)
    source_path = partition_path("mbo", contract, day, root)
    destination = mbpn_partition_path(contract, day, depth, root)
    check_partition_path(root, source_path, allow_missing=False)
    check_destination(root, destination, overwrite=overwrite)
    if _expected is not None:
        if overwrite != (_expected.destination is not None):
            raise BuildPreconditionError("Overwrite differs from approved plan")
        _expected.check(root, source_path, destination)
    generator = _identity()
    if _generator is not None and generator != _generator:
        raise BuildPreconditionError("Generator context changed")
    stats = ReplayStats()
    with ExitStack() as staging:
        with source_path.open("rb") as handle:
            fingerprint = fingerprint_source(source_path, handle, data_root=root)
            if _expected is not None:
                if fingerprint.stat != _expected.source or (
                    _expected.source_sha256 is not None and
                    fingerprint.sha256 != _expected.source_sha256
                ):
                    raise BuildPreconditionError("Source revision differs from approved plan")
                _expected.check(root, source_path, destination)
            with close_preserving_error(pq.ParquetFile(handle, page_checksum_verification=True)) as source:
                temporary = staging.enter_context(staged_file(root, destination, overwrite=overwrite))
                with close_preserving_error(pq.ParquetWriter(
                        temporary, mbpn_schema(depth), compression="zstd",
                        write_page_checksum=True)) as writer:
                    for batch in iter_mbpn_batches(
                            source, contract=contract, depth=depth, stats=stats,
                            read_batch_size=read_batch_size, write_batch_size=write_batch_size):
                        writer.write_batch(batch)
                    metadata = _metadata(fingerprint, generator, depth, stats)
                    writer.add_key_value_metadata(metadata)
                assert_source_unchanged(source_path, handle, fingerprint)
                validate_staged_mbpn(source, temporary, depth=depth, metadata=metadata,
                                     stats=stats, batch_size=read_batch_size)
                assert_source_unchanged(source_path, handle, fingerprint)
        if _identity() != generator:
            raise RuntimeError("Generator identity changed during build")
        check_partition_path(root, source_path, allow_missing=False)
        assert_source_path_unchanged(source_path, fingerprint)
        result = MBPNBuildResult(
            source_path, destination, depth, stats.source_rows, stats.snapshots,
            fingerprint.sha256, temporary.stat().st_size, stats.counters(),
            time.perf_counter() - started, fingerprint.stat.size_bytes, _peak_rss_bytes())
        if _expected is not None:
            _expected.check(root, source_path, destination)
        publish_staged(root, temporary, destination, overwrite=overwrite)
        return result
