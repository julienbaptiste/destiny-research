"""Read-only, multi-source OHLCV freshness against one discovery snapshot.

Full verification uses exact content lineage and independent bar reconciliation.
Quick inspection never certifies UP_TO_DATE. No source or output is written.
The planner/executor must recheck global discovery before authorizing writes.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
import re
import stat
from types import MappingProxyType
from typing import Mapping

import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.common.atomic import check_partition_path, close_preserving_error
from DestinyResearch.data.common.lineage import SourceChangedError, SourceStat
from DestinyResearch.data.paths import DateLike, ohlcv_partition_path, parse_date
from DestinyResearch.tools.inventory import _files
from .build_ohlcv import _open_tape
from .build_trades import partition_snapshot
from .freshness import FreshnessStatus
from .intervals import IntervalLike, parse_interval
from .ohlcv_metadata import (
    IncompatibleVersionError, OHLCVFooter, TapeDependency,
    dependency_manifest, read_ohlcv_footer,
)
from .ohlcv_validation import (
    OHLCVIntegrityError, OHLCVSourceIntegrityError, ValidationSource,
    validate_staged_ohlcv,
)
from .temporal_index import IndexIssue, TemporalEntry, TemporalIndex


OutputKey = tuple[str, date, str]


@dataclass(frozen=True, slots=True)
class OutputObservation:
    key: OutputKey
    path: Path
    snapshot: SourceStat
    footer: OHLCVFooter | None
    status: str
    detail: str = ""


@dataclass(frozen=True, slots=True)
class OHLCVInventory:
    root: Path
    outputs: Mapping[OutputKey, OutputObservation]
    issues: tuple[IndexIssue, ...]
    discovery_complete: bool


@dataclass(frozen=True, slots=True)
class OHLCVInspection:
    contract: str
    utc_date: date
    interval: str
    destination_path: Path
    destination_stat: SourceStat | None = None
    dependencies: tuple[TemporalEntry, ...] = ()
    recorded_dependencies: tuple[TapeDependency, ...] = ()
    recorded_revisions_sha256: str | None = None
    current_revisions_sha256: str | None = None
    source_status: str = "UNKNOWN"
    destination_status: str = "UNKNOWN"
    freshness: FreshnessStatus | None = None
    reason_code: str = "NOT_INSPECTED"
    detail: str = ""
    blocked: bool = False


def _output_key(root: Path, path: Path) -> OutputKey:
    relative = path.relative_to(root/"derived"/"ohlcv")
    if not relative.parts or not relative.parts[0].startswith("interval="):
        raise ValueError("Missing canonical OHLCV interval directory")
    name = relative.parts[0].split("=",1)[1]
    interval = parse_interval(name)
    if interval.name != name:
        raise ValueError("Noncanonical OHLCV interval alias in physical path")
    match = re.fullmatch(r"(.+)_([0-9]{8})_ohlcv\.parquet", path.name)
    if match is None:
        raise ValueError("Noncanonical OHLCV filename")
    contract, label = match.groups()
    day = parse_date(label)
    if path != ohlcv_partition_path(contract, day, interval, root):
        raise ValueError("OHLCV path differs from canonical key")
    return contract, day, name


def discover_ohlcv_outputs(index: TemporalIndex) -> OHLCVInventory:
    """Discover every materialized frequency, including malformed output footers.

    Missing dependencies from any readable footer remain evidence even if the
    temporal cache was deleted. Unknown paths or access failures fail closed.
    """
    root = index.root
    base = root/"derived"/"ohlcv"
    for parent in (root/"derived", base):
        try:
            mode = parent.lstat().st_mode
        except FileNotFoundError:
            return OHLCVInventory(root, MappingProxyType({}), (), True)
        except OSError as exc:
            return OHLCVInventory(root, MappingProxyType({}),
                                  (IndexIssue(str(parent), "OUTPUT_DISCOVERY_ERROR", str(exc)),), False)
        if not stat.S_ISDIR(mode):
            return OHLCVInventory(root, MappingProxyType({}),
                                  (IndexIssue(str(parent), "OUTPUT_DISCOVERY_ERROR",
                                              "Not a real directory"),), False)
    outputs = {}
    raw = []
    issues = []
    for path, _ in _files(root, base, raw):
        if path.suffix != ".parquet":
            continue
        relative = path.relative_to(root).as_posix()
        try:
            key = _output_key(root, path)
            check_partition_path(root, path, allow_missing=False)
            snapshot = SourceStat.from_stat(path.lstat())
            if key in outputs:
                raise ValueError("Duplicate OHLCV key")
        except (OSError, ValueError) as exc:
            issues.append(IndexIssue(relative, "OUTPUT_DISCOVERY_ERROR", str(exc)))
            continue
        contract, day, interval = key
        footer = None
        detail = ""
        try:
            footer = read_ohlcv_footer(pq.read_metadata(path), contract=contract,
                                       utc_date=day, interval=interval)
            status = "FOOTER_VALID"
        except IncompatibleVersionError as exc:
            status, detail = "INCOMPATIBLE", str(exc)
        except (pa.ArrowInvalid, ValueError) as exc:
            status, detail = "INVALID", str(exc)
        except (OSError, pa.ArrowException) as exc:
            status, detail = "UNAVAILABLE", str(exc)
        try:
            if partition_snapshot(root, path) != snapshot:
                raise SourceChangedError("Output changed during discovery")
        except (OSError, ValueError, SourceChangedError) as exc:
            issues.append(IndexIssue(relative, "OUTPUT_DISCOVERY_ERROR", str(exc), contract))
            continue
        outputs[key] = OutputObservation(key, path, snapshot, footer, status, detail)
    issues.extend(IndexIssue(row["path"], row["code"], row["detail"]) for row in raw)
    return OHLCVInventory(root, MappingProxyType(outputs), tuple(issues), not issues)


@dataclass(frozen=True, slots=True)
class FreshnessContext:
    index: TemporalIndex
    outputs: OHLCVInventory
    missing_unknown_bounds: Mapping[str, tuple[str, ...]]
    missing_by_date: Mapping[tuple[str, date], tuple[str, ...]]

    @classmethod
    def from_index(cls, index: TemporalIndex) -> FreshnessContext:
        outputs = discover_ohlcv_outputs(index)
        unknown = {}
        by_date = {}
        indexed_missing = {e.dependency.path for e in index.entries
                           if e.verification_status == "MISSING"}
        for output in outputs.outputs.values():
            if output.footer is None:
                continue
            contract, day, _ = output.key
            for dep in output.footer.manifest.dependencies:
                if index.source_snapshot(dep.path) is None:
                    by_date.setdefault((contract, day), set()).add(dep.path)
                    # No trustworthy temporal bounds survived index loss:
                    # block the contract, not merely the dates already observed.
                    if dep.path not in indexed_missing:
                        unknown.setdefault(contract, set()).add(dep.path)
        return cls(index, outputs,
                   MappingProxyType({k: tuple(sorted(v)) for k,v in unknown.items()}),
                   MappingProxyType({k: tuple(sorted(v)) for k,v in by_date.items()}))

    def target_dates(self, contract: str) -> tuple[date, ...]:
        """Union current dates, prior date evidence and materialized output dates.

        Prior-only dates are inspection keys, never authorization to fabricate
        empty partitions or silently delete an output.
        """
        days = set(self.index.expected_dates(contract))
        for entry in self.index.previous_entries:
            if entry.dependency.contract == contract:
                days.add(parse_date(entry.dependency.physical_date))
                days.update(entry.observed_utc_dates)
        days.update(day for c, day, _ in self.outputs.outputs if c == contract)
        return tuple(sorted(days))


def inspect_ohlcv_partition(context: FreshnessContext, contract: str, utc_date: DateLike,
                            interval: IntervalLike, *, batch_size: int = 100_000) -> OHLCVInspection:
    """Classify a canonical output using an already refreshed temporal index.

    No concurrent writers are allowed. A caller must not reuse this context
    after a mutation. Full means immediate tape identity and exact bar parity,
    not transitive MBO freshness or exchange/acquisition completeness.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    index = context.index
    root, day, frequency = index.root, parse_date(utc_date), parse_interval(interval)
    destination = ohlcv_partition_path(contract, day, frequency, root)
    output = context.outputs.outputs.get((contract, day, frequency.name))
    expected = None if output is None else output.snapshot
    result = OHLCVInspection(contract, day, frequency.name, destination, expected,
                             destination_status="MISSING" if output is None else output.status)
    if output is not None and output.footer is not None:
        manifest = output.footer.manifest
        result = replace(result, recorded_dependencies=manifest.dependencies,
                         recorded_revisions_sha256=manifest.revisions_sha256)

    def finish(**kw):
        try:
            if partition_snapshot(root, destination) != expected:
                raise SourceChangedError("Destination changed since discovery")
            for entry in result.dependencies:
                if partition_snapshot(root, root/entry.dependency.path) != entry.snapshot:
                    raise SourceChangedError("Tape changed since temporal refresh")
            # A previously referenced missing file must stay absent in this
            # snapshot, even when it was recovered only from an output footer.
            missing = (context.missing_unknown_bounds.get(contract, ()) +
                       context.missing_by_date.get((contract, day), ()))
            for relative in set(missing):
                if partition_snapshot(root, root/relative) is not None:
                    raise SourceChangedError("Missing tape reappeared since discovery")
        except (OSError, ValueError, SourceChangedError) as exc:
            return replace(result, blocked=True, freshness=None,
                           reason_code="SNAPSHOT_CHANGED_OR_UNAVAILABLE", detail=str(exc))
        return replace(result, **kw)

    if not context.outputs.discovery_complete or not index.discovery_complete:
        return finish(blocked=True, reason_code="INCOMPLETE_DISCOVERY")
    # Distinguish invalid or unreadable sources from a known absent file.
    if any(i.code != "SOURCE_MISSING" and i.contract in (None, contract) for i in index.issues):
        return finish(source_status="INVALID_OR_UNAVAILABLE", blocked=True,
                      reason_code="SOURCE_DISCOVERY_UNRESOLVED")
    if (context.missing_unknown_bounds.get(contract) or
            context.missing_by_date.get((contract, day))):
        return finish(source_status="MISSING", freshness="SOURCE_MISSING",
                      blocked=True, reason_code="RECORDED_DEPENDENCY_MISSING")
    try:
        entries = index.resolve(contract, day)
    except FileNotFoundError as exc:
        return finish(source_status="MISSING", freshness="SOURCE_MISSING", blocked=True,
                      reason_code="INDEXED_DEPENDENCY_MISSING", detail=str(exc))
    except ValueError as exc:
        return finish(blocked=True, reason_code="SOURCE_DISCOVERY_UNRESOLVED", detail=str(exc))

    if not entries:
        return finish(source_status="NO_TARGET_EVIDENCE", blocked=True,
                      reason_code="NO_EXPECTED_TARGET", detail="No current anchor or observed UTC event")
    manifest = dependency_manifest(contract, (entry.dependency for entry in entries))
    result = replace(result, dependencies=entries, current_revisions_sha256=manifest.revisions_sha256,
                     source_status="HASH_VERIFIED" if index.verification == "full" else "PROVISIONAL")
    if output is None:
        return finish(freshness="MISSING", reason_code="DESTINATION_MISSING")
    if output.status == "UNAVAILABLE":
        return finish(blocked=True, reason_code="DESTINATION_READ_ERROR", detail=output.detail)
    if output.status == "INCOMPATIBLE":
        return finish(freshness="STALE", reason_code="INCOMPATIBLE_VERSIONS", detail=output.detail)
    if output.status == "INVALID":
        return finish(freshness="INVALID", reason_code="DESTINATION_FOOTER_INVALID", detail=output.detail)
    if index.verification != "full":
        # Even cached equal hashes are only hints: newly changed bounds or
        # stale cache entries cannot establish a full dependency-set match.
        return finish(freshness="UNVERIFIED",
                      reason_code="HASH_OR_COVERAGE_UNVERIFIED")
    if any(e.verification_status != "HASH_VERIFIED" for e in entries):
        return finish(blocked=True, reason_code="SOURCE_HASH_UNVERIFIED")
    if result.recorded_revisions_sha256 != manifest.revisions_sha256:
        return finish(freshness="STALE", reason_code="DEPENDENCY_REVISIONS_DIFFER")

    def reference_inputs():
        for entry in entries:
            dep = entry.dependency
            try:
                with _open_tape(root, root/dep.path, contract=contract,
                                day=parse_date(dep.physical_date), expected=entry.snapshot,
                                timings=[0.0]) as (reader, observed):
                    if observed.lineage.dependency != dep:
                        raise SourceChangedError("Tape revision changed since index refresh")
                    yield ValidationSource(observed.lineage, reader.iter_batches(
                        batch_size=batch_size, use_threads=False))
            except (OSError, pa.ArrowException, ValueError) as exc:
                raise OHLCVSourceIntegrityError(f"Cannot validate tape {dep.path}: {exc}") from exc

    try:
        metadata = {k.decode("utf-8"): v.decode("utf-8")
                    for k,v in (pq.read_metadata(destination).metadata or {}).items()
                    if k.startswith(b"destiny.")}
        with close_preserving_error(reference_inputs()) as sources:
            footer = validate_staged_ohlcv(
                sources, destination, contract=contract, utc_date=day, interval=frequency,
                expected_metadata=metadata, batch_size=batch_size, allow_stat_only_revision=True)
        if footer != output.footer:
            raise SourceChangedError("Destination footer changed since discovery")
    except OHLCVSourceIntegrityError as exc:
        return finish(source_status="INVALID", blocked=True,
                      reason_code="SOURCE_CONTENT_INVALID", detail=str(exc))
    except (OHLCVIntegrityError, pa.ArrowInvalid) as exc:
        return finish(destination_status="INVALID", freshness="INVALID",
                      reason_code="DESTINATION_CONTENT_INVALID", detail=str(exc))
    except (OSError, pa.ArrowException, SourceChangedError, ValueError) as exc:
        return finish(blocked=True, reason_code="VERIFICATION_UNRESOLVED", detail=str(exc))
    return finish(source_status="VERIFIED", destination_status="VERIFIED",
                  freshness="UP_TO_DATE", reason_code="EXACT_RECONCILIATION_PASSED")
