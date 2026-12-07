"""RD.2.B.2 read-only MBP-N footer inspection and exact full verification.

Quick is provisional. Full verifies source bytes and every logical snapshot
against the version-compatible replay, not an independent LOB oracle.
No output is written and no unrequested depth is generated.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import json
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.parquet as pq

from config import DATA_ROOT
from DestinyResearch.data.common.atomic import check_partition_path, close_preserving_error
from DestinyResearch.data.common.lineage import (
    SourceStat, SourceChangedError, fingerprint_source, assert_source_unchanged,
    assert_source_path_unchanged,
)
from DestinyResearch.data.derived.mbpn_core import (
    SCHEMA_VERSION, CONTRACT_VERSION, GENERATOR_VERSION, ReplayStats, MBPNInputError,
    iter_mbpn_batches, mbpn_schema,
)
from DestinyResearch.data.paths import (
    check_mbpn_depth, mbpn_partition_path, partition_path, parse_date,
)
from ingestion.schema import NORMALIZED_MBO_SCHEMA


COMPATIBLE_VERSIONS = frozenset({
    (SCHEMA_VERSION, CONTRACT_VERSION, GENERATOR_VERSION),
})
_KEYS = frozenset("destiny." + key for key in (
    "dataset", "depth", "schema_version", "contract_version", "generator.version",
    "generator.git_commit", "generated_at_utc", "source.dataset", "source.path",
    "source.sha256", "source.size_bytes", "source.mtime_ns", "source.row_count",
    "snapshot_count", "quality_counters",
))
_COUNTER_KEYS = frozenset(ReplayStats().counters())
_MAX_U64 = (1 << 64) - 1


@dataclass(frozen=True, slots=True)
class MBPNInspection:
    source_path: Path
    destination_path: Path
    depth: int
    source_stat: SourceStat | None = None
    destination_stat: SourceStat | None = None
    source_status: str = "UNKNOWN"
    destination_status: str = "UNKNOWN"
    freshness: str | None = None
    reason_code: str = "NOT_INSPECTED"
    detail: str = ""
    blocked: bool = False
    source_rows: int | None = None
    snapshots: int | None = None
    recorded_sha256: str | None = None
    verified_sha256: str | None = None
    quality_counters: dict[str, int] | None = None


def _snapshot(root, path):
    """Distinguish a missing canonical path from unsafe/inaccessible paths."""
    try:
        check_partition_path(root, path, allow_missing=False)
        return SourceStat.from_stat(path.lstat())
    except FileNotFoundError:
        return None


def _uint(text, key):
    if not re.fullmatch(r"0|[1-9][0-9]{0,19}", text):
        raise ValueError(f"Invalid decimal metadata: {key}")
    value = int(text)
    if value > _MAX_U64:
        raise ValueError(f"Metadata exceeds uint64: {key}")
    return value


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate quality counter: {key}")
        result[key] = value
    return result


def read_mbpn_footer(meta, *, source_relative, depth):
    """Validate depth, lineage encoding and counter consistency; no source access."""
    check_mbpn_depth(depth)
    raw = meta.metadata or {}
    m = {k.decode("utf-8"): v.decode("utf-8") for k, v in raw.items()
         if k.startswith(b"destiny.")}
    if set(m) != _KEYS or b"ARROW:schema" not in raw:
        raise ValueError("Missing or unexpected MBP-N lineage keys / Arrow schema")
    if (m["destiny.dataset"], m["destiny.source.dataset"]) != ("mbpn", "mbo"):
        raise ValueError("Invalid dataset identity in lineage")
    if m["destiny.depth"] != str(depth):
        raise ValueError("Lineage depth differs from canonical physical key")
    if m["destiny.source.path"] != source_relative:
        raise ValueError("Lineage source path differs from canonical physical key")
    if not re.fullmatch(r"[0-9a-f]{64}", m["destiny.source.sha256"]):
        raise ValueError("Malformed source SHA-256")
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", m["destiny.generator.git_commit"]):
        raise ValueError("Malformed generator commit")
    versions = tuple(m["destiny." + key] for key in (
        "schema_version", "contract_version", "generator.version"))
    if any(not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", v) for v in versions):
        raise ValueError("Malformed version")
    if datetime.fromisoformat(m["destiny.generated_at_utc"]).utcoffset() != timedelta(0):
        raise ValueError("Generation timestamp must be explicitly UTC")
    _uint(m["destiny.source.size_bytes"], "source.size_bytes")
    if not re.fullmatch(r"-?(0|[1-9][0-9]{0,19})", m["destiny.source.mtime_ns"]):
        raise ValueError("Malformed source mtime")
    rows = _uint(m["destiny.source.row_count"], "source.row_count")
    snapshots = _uint(m["destiny.snapshot_count"], "snapshot_count")
    if snapshots != meta.num_rows or snapshots > rows:
        raise ValueError("Inconsistent source/snapshot row counts")
    text = m["destiny.quality_counters"]
    counters = json.loads(text, object_pairs_hook=_unique_pairs)
    if (not isinstance(counters, dict) or set(counters) != _COUNTER_KEYS or
            any(type(n) is not int or not 0 <= n <= _MAX_U64 for n in counters.values()) or
            text != json.dumps(counters, sort_keys=True, separators=(",", ":"))):
        raise ValueError("Invalid MBP-N quality counters")
    if (sum(n for k, n in counters.items() if k.startswith("action.")) != rows or
            any(n > rows for n in counters.values()) or
            counters["snapshot_only_groups"] + snapshots > counters["terminal_groups"] or
            counters["anomaly_groups"] > min(counters["anomaly_rows"], counters["terminal_groups"]) or
            counters["anomaly_rows"] != counters["norm_flag.N_VALIDATION_ANOMALY"] or
            counters["terminal_groups"] != counters["flag.F_LAST"] or
            counters["orphan_cancel"] + counters["unspecified_price_cancel"] > counters["action.CANCEL"] or
            counters["orphan_modify"] > counters["action.MODIFY"] or
            counters["crossed_snapshots"] + counters["locked_snapshots"] > snapshots or
            max(counters["bid_depth_limited_snapshots"], counters["ask_depth_limited_snapshots"]) > snapshots):
        raise ValueError("Inconsistent MBP-N quality counters")
    if versions[0] == SCHEMA_VERSION and not meta.schema.to_arrow_schema().equals(
            mbpn_schema(depth), check_metadata=False):
        raise ValueError("Declared current MBP-N schema differs from canonical schema")
    return m, versions, snapshots, counters


class _SourceInvalid(ValueError):
    pass


class _DestinationInvalid(ValueError):
    pass


def _source_batches(reader, contract, depth, stats, batch_size):
    # Keep source corruption distinct from definite output mismatch. Unknown
    # access errors propagate as unresolved, never authorize replacement.
    try:
        yield from iter_mbpn_batches(reader, contract=contract, depth=depth, stats=stats,
                                     read_batch_size=batch_size, write_batch_size=batch_size)
    except (MBPNInputError, pa.ArrowInvalid, ValueError) as exc:
        raise _SourceInvalid(str(exc)) from exc


def _output_batches(reader, batch_size):
    try:
        yield from reader.iter_batches(batch_size=batch_size)
    except (pa.ArrowInvalid, ValueError) as exc:
        raise _DestinationInvalid(str(exc)) from exc


def _compare_exact(source, output, *, contract, depth, snapshots, counters, batch_size):
    """Align arbitrary batch boundaries and compare all columns including nulls.

    If values differ, continue exhausting the source so a later invalid MBO
    cannot be misreported merely as a bad destination. No entire-file table.
    """
    stats = ReplayStats()
    expected = iter(_source_batches(source, contract, depth, stats, batch_size))
    actual = iter(_output_batches(output, batch_size))
    left = next(expected, None)
    right = next(actual, None)
    i = j = offset = 0
    mismatch = None
    while left is not None and right is not None:
        n = min(left.num_rows-i, right.num_rows-j)
        if n and not left.slice(i, n).equals(right.slice(j, n), check_metadata=False):
            mismatch = offset
            break
        offset += n
        i += n
        j += n
        if i == left.num_rows:
            left, i = next(expected, None), 0
        if j == right.num_rows:
            right, j = next(actual, None), 0
    if mismatch is None and (left is not None or right is not None):
        mismatch = offset
    # Exhaust even after a value/count mismatch; statistics belong to the
    # complete source revision, not just the prefix preceding a mismatch.
    for _ in expected:
        pass
    if mismatch is not None:
        raise _DestinationInvalid(f"Exact snapshot mismatch at or after output row {mismatch}")
    if stats.snapshots != snapshots or stats.counters() != counters:
        raise _DestinationInvalid("Exact source/snapshot quality counter reconciliation failed")


def inspect_mbpn_partition(root, contract, day, depth, *, full=False,
                           batch_size=20_000):
    """Read-only one-key inspection; no implicit generation, no legacy fallback."""
    check_mbpn_depth(depth)
    if type(full) is not bool or type(batch_size) is not int or batch_size <= 0:
        raise ValueError("Invalid verification parameters")
    root = Path(DATA_ROOT if root is None else root).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    day = parse_date(day)
    source = partition_path("mbo", contract, day, root)
    dest = mbpn_partition_path(contract, day, depth, root)
    result = MBPNInspection(source, dest, depth)

    def finish(**kw):
        try:
            if (_snapshot(root, source) != result.source_stat or
                    _snapshot(root, dest) != result.destination_stat):
                raise SourceChangedError("Partition changed during inspection")
        except (OSError, ValueError, SourceChangedError) as exc:
            return replace(result, freshness=None, blocked=True,
                           reason_code="SNAPSHOT_CHANGED_OR_UNAVAILABLE", detail=str(exc))
        return replace(result, **kw)

    try:
        result = replace(result, source_stat=_snapshot(root, source))
    except (OSError, ValueError) as exc:
        return replace(result, source_status="UNAVAILABLE", blocked=True,
                       reason_code="SOURCE_PATH_ERROR", detail=str(exc))
    try:
        result = replace(result, destination_stat=_snapshot(root, dest))
    except (OSError, ValueError) as exc:
        return replace(result, destination_status="UNAVAILABLE", blocked=True,
                       reason_code="DESTINATION_PATH_ERROR", detail=str(exc))
    if result.source_stat is None:
        return finish(source_status="MISSING", freshness="SOURCE_MISSING", blocked=True,
                      destination_status="MISSING" if result.destination_stat is None else "PRESENT",
                      reason_code="SOURCE_MISSING")
    try:
        meta = pq.read_metadata(source)
        if (not meta.schema.to_arrow_schema().equals(NORMALIZED_MBO_SCHEMA, check_metadata=False)
                or not 0 <= meta.num_rows <= _MAX_U64):
            raise ValueError("Invalid canonical MBO schema/row count")
    except (pa.ArrowInvalid, ValueError) as exc:
        return finish(source_status="INVALID", blocked=True,
                      reason_code="SOURCE_FOOTER_INVALID", detail=str(exc))
    except (OSError, pa.ArrowException) as exc:
        return finish(source_status="UNAVAILABLE", blocked=True,
                      reason_code="SOURCE_READ_ERROR", detail=str(exc))
    result = replace(result, source_status="FOOTER_VALID", source_rows=meta.num_rows)
    if result.destination_stat is None:
        return finish(destination_status="MISSING", freshness="MISSING",
                      reason_code="DESTINATION_MISSING")
    try:
        metadata, versions, snapshots, counters = read_mbpn_footer(
            pq.read_metadata(dest), source_relative=source.relative_to(root).as_posix(),
            depth=depth)
    except (pa.ArrowInvalid, ValueError) as exc:
        return finish(destination_status="INVALID", freshness="INVALID",
                      reason_code="DESTINATION_FOOTER_INVALID", detail=str(exc))
    except (OSError, pa.ArrowException) as exc:
        return finish(destination_status="UNAVAILABLE", blocked=True,
                      reason_code="DESTINATION_READ_ERROR", detail=str(exc))
    result = replace(result, destination_status="FOOTER_VALID", snapshots=snapshots,
                     recorded_sha256=metadata["destiny.source.sha256"], quality_counters=counters)
    if versions not in COMPATIBLE_VERSIONS:
        return finish(freshness="STALE", reason_code="INCOMPATIBLE_VERSIONS",
                      detail="/".join(versions))
    if not full:
        matches = (
            metadata["destiny.source.size_bytes"] == str(result.source_stat.size_bytes)
            and metadata["destiny.source.mtime_ns"] == str(result.source_stat.mtime_ns)
            and metadata["destiny.source.row_count"] == str(result.source_rows))
        return finish(freshness="UNVERIFIED",
                      reason_code="HASH_NOT_VERIFIED" if matches else "SOURCE_STAT_DIFFERS")
    try:
        with close_preserving_error(source.open("rb")) as handle:
            fp = fingerprint_source(source, handle, data_root=root)
            if fp.stat != result.source_stat:
                raise SourceChangedError("Source changed since footer inspection")
            result = replace(result, verified_sha256=fp.sha256)
            if fp.sha256 != result.recorded_sha256:
                decision = dict(freshness="STALE", reason_code="SOURCE_HASH_DIFFERS")
            elif (metadata["destiny.source.size_bytes"] != str(fp.stat.size_bytes)
                  or metadata["destiny.source.row_count"] != str(result.source_rows)):
                decision = dict(destination_status="INVALID", freshness="INVALID",
                                reason_code="LINEAGE_SOURCE_FACT_MISMATCH")
            else:
                try:
                    reader = pq.ParquetFile(handle, page_checksum_verification=True)
                except (pa.ArrowInvalid, ValueError) as exc:
                    raise _SourceInvalid(str(exc)) from exc
                with close_preserving_error(reader):
                    try:
                        output = pq.ParquetFile(dest, page_checksum_verification=True)
                    except (pa.ArrowInvalid, ValueError) as exc:
                        raise _DestinationInvalid(str(exc)) from exc
                    with close_preserving_error(output):
                        _compare_exact(reader, output, contract=contract, depth=depth,
                                       snapshots=snapshots, counters=counters, batch_size=batch_size)
                decision = dict(source_status="VERIFIED", destination_status="VERIFIED",
                                freshness="UP_TO_DATE", reason_code="EXACT_REPLAY_PASSED")
            assert_source_unchanged(source, handle, fp)
        assert_source_path_unchanged(source, fp)
    except _SourceInvalid as exc:
        return finish(source_status="INVALID", blocked=True,
                      reason_code="SOURCE_CONTENT_INVALID", detail=str(exc))
    except _DestinationInvalid as exc:
        return finish(destination_status="INVALID", freshness="INVALID",
                      reason_code="DESTINATION_CONTENT_INVALID", detail=str(exc))
    except (OSError, pa.ArrowException, SourceChangedError, ValueError) as exc:
        return finish(blocked=True, reason_code="VERIFICATION_UNRESOLVED", detail=str(exc))
    return finish(**decision)
