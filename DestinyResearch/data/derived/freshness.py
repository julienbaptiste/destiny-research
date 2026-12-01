"""Read-only Trades Only inspection and exact freshness verification.

A footer-valid source is not an event-qualified source. Only full verification
of a matching revision reconciles every tape row. Unknown I/O or changing
files block decisions rather than being classified as missing or stale.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
import re
from typing import Literal

import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.common.atomic import check_partition_path, close_preserving_error
from DestinyResearch.data.common.lineage import (
    SourceStat, SourceChangedError, fingerprint_source, assert_source_unchanged,
    assert_source_path_unchanged,
)
from DestinyResearch.data.derived.metadata import TRADES_GENERATOR_VERSION, UINT64_MAX
from DestinyResearch.data.derived.schemas import (
    TRADES_SCHEMA, TRADES_SCHEMA_VERSION, TRADES_CONTRACT_VERSION,
)
from DestinyResearch.data.derived.validation import (
    SourceIntegrityError, TradesIntegrityError, validate_staged_trades,
)
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


FreshnessStatus = Literal["MISSING", "UNVERIFIED", "UP_TO_DATE", "STALE",
                          "INVALID", "SOURCE_MISSING"]
# Explicit policy; future output-equivalent generator versions must be
# reviewed and added here, never inferred from SemVer or Git HEAD.
COMPATIBLE_VERSIONS = frozenset({
    (TRADES_SCHEMA_VERSION, TRADES_CONTRACT_VERSION, TRADES_GENERATOR_VERSION),
})
_KEYS = frozenset("destiny." + key for key in (
    "dataset", "schema_version", "contract_version", "source.dataset",
    "source.path", "source.sha256", "source.size_bytes", "source.mtime_ns",
    "source.row_count", "generator.version", "generator.git_commit",
    "generated_at_utc", "trade_count", "trade_volume",
))


@dataclass(frozen=True, slots=True)
class PartitionInspection:
    source_path: Path
    destination_path: Path
    source_stat: SourceStat | None = None
    destination_stat: SourceStat | None = None
    source_status: str = "UNKNOWN"
    destination_status: str = "UNKNOWN"
    freshness: FreshnessStatus | None = None
    reason_code: str = "NOT_INSPECTED"
    detail: str = ""
    blocked: bool = False
    source_rows: int | None = None
    trade_count: int | None = None
    trade_volume: int | None = None
    recorded_sha256: str | None = None
    verified_sha256: str | None = None


def _snapshot(root: Path, path: Path) -> SourceStat | None:
    try:
        check_partition_path(root, path, allow_missing=False)
        return SourceStat.from_stat(path.lstat())
    except FileNotFoundError:
        return None


def _stable(root: Path, path: Path, observed: SourceStat | None) -> None:
    if _snapshot(root, path) != observed:
        raise SourceChangedError(f"Partition changed during inspection: {path}")


def _uint(text: str, key: str) -> int:
    if not re.fullmatch(r"0|[1-9][0-9]{0,19}", text):
        raise ValueError(f"Invalid decimal metadata: {key}")
    value = int(text)
    if value > UINT64_MAX:
        raise ValueError(f"Metadata exceeds uint64: {key}")
    return value


def _parse_metadata(meta, source_relative: str) -> tuple[dict[str, str], int, int]:
    raw = meta.metadata or {}
    m = {k.decode("utf-8"): v.decode("utf-8")
         for k, v in raw.items() if k.startswith(b"destiny.")}
    if set(m) != _KEYS or b"ARROW:schema" not in raw:
        raise ValueError("Missing or unexpected lineage keys / Arrow schema")
    if (m["destiny.dataset"], m["destiny.source.dataset"]) != ("trades", "mbo"):
        raise ValueError("Invalid dataset identity in lineage")
    if m["destiny.source.path"] != source_relative:
        raise ValueError("Lineage source path differs from canonical physical key")
    if not re.fullmatch(r"[0-9a-f]{64}", m["destiny.source.sha256"]):
        raise ValueError("Malformed source SHA-256")
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", m["destiny.generator.git_commit"]):
        raise ValueError("Malformed generator commit")
    for key in ("schema_version", "contract_version", "generator.version"):
        if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", m["destiny." + key]):
            raise ValueError(f"Malformed version: {key}")
    timestamp = datetime.fromisoformat(m["destiny.generated_at_utc"])
    if timestamp.utcoffset() != timedelta(0):
        raise ValueError("Generation timestamp must be explicitly UTC")
    _uint(m["destiny.source.size_bytes"], "source.size_bytes")
    if not re.fullmatch(r"-?(0|[1-9][0-9]{0,19})", m["destiny.source.mtime_ns"]):
        raise ValueError("Malformed source mtime")
    rows = _uint(m["destiny.source.row_count"], "source.row_count")
    count = _uint(m["destiny.trade_count"], "trade_count")
    volume = _uint(m["destiny.trade_volume"], "trade_volume")
    if count != meta.num_rows or count > rows or volume > count * ((1 << 32) - 1):
        raise ValueError("Inconsistent recorded count or volume")
    return m, count, volume


def inspect_trades_partition(root: Path, contract: str, day, *,
                             full: bool = False, batch_size: int = 100_000) -> PartitionInspection:
    """Inspect one canonical key, with no writes, repair, or implicit generation.

    Root must be resolved. A blocked inspection never authorizes replacement.
    INVALID is reserved for definite tape defects, not ambiguous access errors.
    """
    if type(full) is not bool or type(batch_size) is not int or batch_size <= 0:
        raise ValueError("Invalid verification parameters")
    source = partition_path("mbo", contract, day, root)
    dest = partition_path("trades", contract, day, root)
    result = PartitionInspection(source, dest)

    def finish(**kw):
        # Recheck both snapshots on every completed decision, including errors.
        try:
            _stable(root, source, result.source_stat)
            _stable(root, dest, result.destination_stat)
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
        return finish(source_status="MISSING", freshness="SOURCE_MISSING",
                      destination_status="MISSING" if result.destination_stat is None else "PRESENT",
                      blocked=True, reason_code="SOURCE_MISSING")
    try:
        source_meta = pq.read_metadata(source)
        if not source_meta.schema.to_arrow_schema().equals(
            NORMALIZED_MBO_SCHEMA, check_metadata=False
        ):
            raise ValueError("Canonical MBO schema mismatch")
        if not 0 <= source_meta.num_rows <= UINT64_MAX:
            raise ValueError("Invalid MBO footer row count")
    except (pa.ArrowInvalid, ValueError) as exc:
        return finish(source_status="INVALID", blocked=True,
                      reason_code="SOURCE_FOOTER_INVALID", detail=str(exc))
    except (OSError, pa.ArrowException) as exc:
        return finish(source_status="UNAVAILABLE", blocked=True,
                      reason_code="SOURCE_READ_ERROR", detail=str(exc))
    result = replace(result, source_status="FOOTER_VALID", source_rows=source_meta.num_rows)
    if result.destination_stat is None:
        return finish(destination_status="MISSING", freshness="MISSING",
                      reason_code="DESTINATION_MISSING")
    try:
        dest_meta = pq.read_metadata(dest)
        metadata, count, volume = _parse_metadata(
            dest_meta, source.relative_to(root).as_posix()
        )
        versions = tuple(metadata["destiny." + k] for k in (
            "schema_version", "contract_version", "generator.version"
        ))
        if versions[0] == TRADES_SCHEMA_VERSION and not dest_meta.schema.to_arrow_schema().equals(
            TRADES_SCHEMA, check_metadata=False
        ):
            raise ValueError("Declared current tape schema differs from canonical schema")
    except (pa.ArrowInvalid, ValueError) as exc:
        return finish(destination_status="INVALID", freshness="INVALID",
                      reason_code="DESTINATION_FOOTER_INVALID", detail=str(exc))
    except (OSError, pa.ArrowException) as exc:
        return finish(destination_status="UNAVAILABLE", blocked=True,
                      reason_code="DESTINATION_READ_ERROR", detail=str(exc))

    result = replace(result, destination_status="FOOTER_VALID", trade_count=count,
                     trade_volume=volume, recorded_sha256=metadata["destiny.source.sha256"])
    if versions not in COMPATIBLE_VERSIONS:
        return finish(freshness="STALE", reason_code="INCOMPATIBLE_VERSIONS",
                      detail="/".join(versions))
    if not full:
        stat_matches = (
            metadata["destiny.source.size_bytes"] == str(result.source_stat.size_bytes)
            and metadata["destiny.source.mtime_ns"] == str(result.source_stat.mtime_ns)
            and metadata["destiny.source.row_count"] == str(result.source_rows)
        )
        return finish(freshness="UNVERIFIED",
                      reason_code="HASH_NOT_VERIFIED" if stat_matches else "SOURCE_STAT_DIFFERS")

    # Hash and reconcile using the same open source descriptor as RD.5.A.
    # A differing hash is sufficient for staleness, not event qualification.
    try:
        with close_preserving_error(source.open("rb")) as fh:
            fp = fingerprint_source(source, fh, data_root=root)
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
                    reader = pq.ParquetFile(fh, page_checksum_verification=True)
                except (OSError, pa.ArrowException, ValueError) as exc:
                    raise SourceIntegrityError(f"Cannot open source reader: {exc}") from exc
                with close_preserving_error(reader):
                    if not reader.schema_arrow.equals(NORMALIZED_MBO_SCHEMA, check_metadata=False):
                        raise SourceIntegrityError("MBO source schema mismatch")
                    if reader.metadata.num_rows != result.source_rows:
                        raise SourceChangedError("MBO row count changed during verification")
                    validate_staged_trades(
                        reader, dest, contract=contract, expected_metadata=metadata,
                        expected_count=count, expected_volume=volume, batch_size=batch_size,
                    )
                decision = dict(source_status="VERIFIED", destination_status="VERIFIED",
                                freshness="UP_TO_DATE", reason_code="EXACT_RECONCILIATION_PASSED")
            assert_source_unchanged(source, fh, fp)
        assert_source_path_unchanged(source, fp)
    except SourceIntegrityError as exc:
        return finish(source_status="INVALID", blocked=True,
                      reason_code="SOURCE_CONTENT_INVALID", detail=str(exc))
    except (TradesIntegrityError, pa.ArrowInvalid) as exc:
        return finish(destination_status="INVALID", freshness="INVALID",
                      reason_code="DESTINATION_CONTENT_INVALID", detail=str(exc))
    except (OSError, pa.ArrowException, SourceChangedError, ValueError) as exc:
        return finish(blocked=True, reason_code="VERIFICATION_UNRESOLVED", detail=str(exc))
    return finish(**decision)
