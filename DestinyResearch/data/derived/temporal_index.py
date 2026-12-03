"""Read-only temporal coverage discovery and explicitly published tape index.

Full refresh hashes and scans every observed tape; quick refresh may reuse
cached coverage on an exact stat match, but cannot certify freshness. The
index is not a proof of upstream MBO completeness. Keep upstream writers
stopped; ordinary stat checks do not constitute a filesystem lock.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from datetime import date, timedelta
from pathlib import Path
import stat
from types import MappingProxyType
from typing import Iterable, Literal, Mapping

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from config import DATA_ROOT
from DestinyResearch.data.common.atomic import (
    check_partition_path, close_preserving_error, publish_staged, staged_file,
)
from DestinyResearch.data.common.lineage import (
    SourceStat, SourceChangedError, assert_source_path_unchanged,
    assert_source_unchanged, fingerprint_source,
)
from DestinyResearch.data.paths import DateLike, RootLike, parse_date, product_dir, product_from_contract
from DestinyResearch.tools.inventory import _files, _identity
from .build_trades import partition_snapshot
from .ohlcv_metadata import TapeDependency, tape_source_lineage


_NS_DAY = 86_400_000_000_000
_EPOCH = date(1970, 1, 1)
_LAST_DAY_END = ((2**64-1)//_NS_DAY)*_NS_DAY
_INDEX_PATH = Path("audits/manifests/trades_temporal_index.parquet")
Verification = Literal["quick", "full"]
Status = Literal["HASH_VERIFIED", "STAT_MATCH", "MISSING"]
_STRINGS = ("provider", "venue", "product", "contract", "physical_date",
            "path", "sha256", "schema_version", "contract_version", "generator_version")
INDEX_SCHEMA = pa.schema([
    *(pa.field(name, pa.string(), nullable=False) for name in _STRINGS),
    pa.field("size_bytes", pa.uint64(), nullable=False),
    pa.field("mtime_ns", pa.int64(), nullable=False),
    pa.field("row_count", pa.uint64(), nullable=False),
    pa.field("device", pa.uint64(), nullable=False),
    pa.field("inode", pa.uint64(), nullable=False),
    pa.field("ctime_ns", pa.int64(), nullable=False),
    pa.field("min_ts_event", pa.uint64()),
    pa.field("max_ts_event", pa.uint64()),
    pa.field("observed_utc_dates", pa.list_(pa.field("element", pa.date32(), nullable=False)), nullable=False),
    pa.field("verification_status", pa.string(), nullable=False),
], metadata={b"destiny.dataset": b"trades_temporal_index", b"destiny.schema_version": b"1.0.0"})


@dataclass(frozen=True, slots=True)
class TemporalEntry:
    dependency: TapeDependency
    snapshot: SourceStat
    min_ts_event: int | None
    max_ts_event: int | None
    observed_utc_dates: tuple[date, ...]
    verification_status: Status

    def __post_init__(self):
        d = self.dependency
        if (d.size_bytes, d.mtime_ns) != (self.snapshot.size_bytes, self.snapshot.mtime_ns):
            raise ValueError("Index dependency/stat mismatch")
        if self.verification_status not in ("HASH_VERIFIED", "STAT_MATCH", "MISSING"):
            raise ValueError("Invalid temporal index verification status")
        days = self.observed_utc_dates
        if tuple(sorted(set(days))) != days or len(days) > d.row_count:
            raise ValueError("Invalid observed UTC date set")
        lo, hi = self.min_ts_event, self.max_ts_event
        if d.row_count == 0:
            if lo is not None or hi is not None or days:
                raise ValueError("Empty tape cannot have event bounds")
        elif (type(lo) is not int or type(hi) is not int
              or not 0 <= lo <= hi < _LAST_DAY_END or not days
              or days[0] != _event_date(lo) or days[-1] != _event_date(hi)):
            raise ValueError("Invalid tape temporal bounds")

    def overlaps(self, day: date) -> bool:
        start = (day-_EPOCH).days*_NS_DAY
        return (self.dependency.physical_date == day.isoformat() or
                (self.min_ts_event is not None and self.min_ts_event < start+_NS_DAY
                 and self.max_ts_event >= start))


@dataclass(frozen=True, slots=True)
class IndexIssue:
    path: str
    code: str
    detail: str
    contract: str | None = None


@dataclass(frozen=True, slots=True)
class TemporalIndex:
    root: Path
    entries: tuple[TemporalEntry, ...]
    issues: tuple[IndexIssue, ...]
    verification: Verification
    discovery_complete: bool
    previous_index: SourceStat | None
    inventory: tuple[tuple[str, SourceStat], ...]
    previous_entries: tuple[TemporalEntry, ...] = ()
    _by_contract: Mapping[str, tuple[TemporalEntry, ...]] = field(init=False, repr=False, compare=False)
    _dates: Mapping[str, tuple[date, ...]] = field(init=False, repr=False, compare=False)
    _snapshots: Mapping[str, SourceStat] = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        grouped = {}
        for entry in self.entries:
            grouped.setdefault(entry.dependency.contract, []).append(entry)
        dates = {}
        for contract, entries in grouped.items():
            days = {parse_date(e.dependency.physical_date) for e in entries}
            for entry in entries:
                days.update(entry.observed_utc_dates)
            dates[contract] = tuple(sorted(days))
        object.__setattr__(self, "_by_contract", MappingProxyType({k: tuple(v) for k,v in grouped.items()}))
        object.__setattr__(self, "_dates", MappingProxyType(dates))
        object.__setattr__(self, "_snapshots", MappingProxyType(dict(self.inventory)))

    def entries_for(self, contract: str) -> tuple[TemporalEntry, ...]:
        return self._by_contract.get(contract, ())

    def source_snapshot(self, relative_path: str) -> SourceStat | None:
        return self._snapshots.get(relative_path)

    def expected_dates(self, contract: str) -> tuple[date, ...]:
        """Include prior missing-tape evidence for planner blocking, not creation."""
        return self._dates.get(contract, ())

    def resolve(self, contract: str, utc_date: DateLike) -> tuple[TemporalEntry, ...]:
        """Return conservative dependencies; fail closed on unresolved coverage."""
        day = parse_date(utc_date)
        if not self.discovery_complete or any(
            issue.code != "SOURCE_MISSING" and issue.contract in (None, contract)
            for issue in self.issues
        ):
            raise ValueError("Incomplete or invalid tape discovery")
        matching = tuple(e for e in self.entries_for(contract) if e.overlaps(day))
        if any(e.verification_status == "MISSING" for e in matching):
            raise FileNotFoundError("Required historical tape dependency is missing")
        if day not in self.expected_dates(contract):
            return ()
        return matching


def _event_date(value: int) -> date:
    return _EPOCH+timedelta(days=value//_NS_DAY)


def _root(data_root: RootLike) -> Path:
    root = Path(DATA_ROOT if data_root is None else data_root).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    return root


def _discover(root: Path, *, contract: str | None = None):
    """Traverse all tapes, or one canonical contract, including path guards."""
    layer = root/"derived"/"trades"
    base = layer
    if contract is not None:
        base = product_dir("trades", product_from_contract(contract), root)/f"contract={contract}"
    parents = [root.joinpath(*base.relative_to(root).parts[:i])
               for i in range(1, len(base.relative_to(root).parts)+1)]
    for parent in parents:
        try:
            mode = parent.lstat().st_mode
        except FileNotFoundError:
            return {}, ()
        except OSError as exc:
            return {}, (IndexIssue(str(parent.relative_to(root)), "walk_error", str(exc)),)
        if not stat.S_ISDIR(mode):
            return {}, (IndexIssue(str(parent.relative_to(root)), "invalid_layer",
                                   "Not a real directory"),)
    raw = []
    issues = []
    found = {}
    for path, _ in _files(root, base, raw):
        if path.suffix != ".parquet":
            continue
        relative = path.relative_to(root).as_posix()
        try:
            identity = _identity(root, "derived/trades", "trades", path)
            check_partition_path(root, path, allow_missing=False)
            found[relative] = (identity, SourceStat.from_stat(path.lstat()))
        except (OSError, ValueError) as exc:
            issues.append(IndexIssue(relative, "invalid_path", str(exc)))
    issues.extend(IndexIssue(row["path"], row["code"], row["detail"]) for row in raw)
    return found, tuple(issues)


def _entry_row(entry: TemporalEntry) -> dict:
    return {**asdict(entry.dependency), "device": entry.snapshot.device,
            "inode": entry.snapshot.inode, "ctime_ns": entry.snapshot.ctime_ns,
            "min_ts_event": entry.min_ts_event, "max_ts_event": entry.max_ts_event,
            "observed_utc_dates": list(entry.observed_utc_dates),
            "verification_status": entry.verification_status}


def _entry_from_row(row: dict) -> TemporalEntry:
    dep = TapeDependency(**{key: row[key] for key in
                          (*_STRINGS, "size_bytes", "mtime_ns", "row_count")})
    snapshot = SourceStat(row["device"], row["inode"], dep.size_bytes,
                          dep.mtime_ns, row["ctime_ns"])
    return TemporalEntry(dep, snapshot, row["min_ts_event"], row["max_ts_event"],
                         tuple(row["observed_utc_dates"]), row["verification_status"])


def _read_index(path: Path) -> tuple[TemporalEntry, ...]:
    with close_preserving_error(pq.ParquetFile(path, page_checksum_verification=True)) as reader:
        if not reader.schema_arrow.equals(INDEX_SCHEMA, check_metadata=False):
            raise ValueError("Temporal index schema mismatch")
        raw = reader.metadata.metadata or {}
        if any(raw.get(k) != v for k, v in INDEX_SCHEMA.metadata.items()):
            raise ValueError("Temporal index version mismatch")
        entries = tuple(_entry_from_row(row) for batch in reader.iter_batches(
            batch_size=4096, use_threads=False) for row in batch.to_pylist())
    keys = [e.dependency.key for e in entries]
    if keys != sorted(set(keys)):
        raise ValueError("Temporal index keys are duplicated or unordered")
    return entries


def _scan(root: Path, relative: str, identity: dict, snapshot: SourceStat,
          batch_size: int) -> TemporalEntry:
    path = root/relative
    check_partition_path(root, path, allow_missing=False)
    with close_preserving_error(path.open("rb")) as handle:
        fp = fingerprint_source(path, handle, data_root=root)
        if fp.stat != snapshot:
            raise SourceChangedError("Tape changed since discovery")
        with close_preserving_error(pq.ParquetFile(
            handle, page_checksum_verification=True
        )) as reader:
            lineage = tape_source_lineage(reader, fp, contract=identity["contract"],
                                           physical_date=identity["partition_date"])
            lo = hi = None
            days = set()
            count = 0
            for batch in reader.iter_batches(columns=["ts_event"], batch_size=batch_size,
                                             use_threads=False):
                events = batch.column(0)
                if events.type != pa.uint64() or events.null_count:
                    raise ValueError("Invalid projected event timestamps")
                if not len(events):
                    continue
                values = events.to_numpy(zero_copy_only=True)
                low, high = int(values.min()), int(values.max())
                if high >= _LAST_DAY_END:
                    raise OverflowError("Event UTC day cannot represent its exclusive end")
                lo = low if lo is None else min(lo, low)
                hi = high if hi is None else max(hi, high)
                days.update(_EPOCH+timedelta(days=int(x))
                            for x in np.unique(values//np.uint64(_NS_DAY)))
                count += len(values)
                if count > lineage.dependency.row_count:
                    raise ValueError("Temporal scan exceeds tape footer count")
            if count != lineage.dependency.row_count:
                raise ValueError("Temporal scan count differs from tape footer")
            assert_source_unchanged(path, handle, fp)
    check_partition_path(root, path, allow_missing=False)
    assert_source_path_unchanged(path, fp)
    return TemporalEntry(lineage.dependency, snapshot, lo, hi,
                         tuple(sorted(days)), "HASH_VERIFIED")


def refresh_temporal_index(*, data_root: RootLike = None, verification: Verification = "full",
                           batch_size: int = 100_000) -> TemporalIndex:
    """Read-only refresh. An absent cache is rebuilt; corrupt cache fails closed.

    A full refresh independently scans projected timestamps even on a hash
    match. A quick stat match uses cached bounds only as provisional evidence.
    Invalid sources block their contract; unknown-path issues block discovery.
    Previously observed missing entries retain their last verified bounds.
    """
    if verification not in ("quick", "full") or type(batch_size) is not int or batch_size <= 0:
        raise ValueError("Invalid temporal index refresh parameters")
    root = _root(data_root)
    path = root/_INDEX_PATH
    old_snapshot = partition_snapshot(root, path)
    previous = {} if old_snapshot is None else {
        e.dependency.path: e for e in _read_index(path)}
    if partition_snapshot(root, path) != old_snapshot:
        raise SourceChangedError("Temporal index changed during read")
    found, discovery_issues = _discover(root)
    issues = list(discovery_issues)
    entries = []
    for relative, (identity, snapshot) in sorted(found.items()):
        prior = previous.get(relative)
        try:
            if (verification == "quick" and prior is not None and
                prior.verification_status != "MISSING" and prior.snapshot == snapshot):
                entries.append(replace(prior, verification_status="STAT_MATCH"))
            else:
                entries.append(_scan(root, relative, identity, snapshot, batch_size))
        except (OSError, ValueError, OverflowError, pa.ArrowException, SourceChangedError) as exc:
            issues.append(IndexIssue(relative, "SOURCE_INVALID", str(exc), identity["contract"]))
            if prior is not None:
                # Preserve prior coverage evidence; the issue blocks this contract.
                entries.append(replace(prior, verification_status="MISSING"))
    for relative, prior in sorted(previous.items()):
        if relative not in found:
            entries.append(replace(prior, verification_status="MISSING"))
            issues.append(IndexIssue(relative, "SOURCE_MISSING",
                                     "Previously indexed tape not observed",
                                     prior.dependency.contract))
    again, extra = _discover(root)
    stable = found == again and not extra
    if not stable:
        issues.append(IndexIssue(".", "DISCOVERY_CHANGED", "Tape inventory changed during refresh"))
        issues.extend(extra)
    return TemporalIndex(root, tuple(sorted(entries, key=lambda e: e.dependency.key)),
                         tuple(issues), verification, not discovery_issues and stable,
                         old_snapshot, tuple(sorted((p, s) for p, (_, s) in found.items())),
                         tuple(sorted(previous.values(), key=lambda e: e.dependency.key)))


def publish_temporal_index(index: TemporalIndex) -> Path:
    """Explicitly persist a complete full refresh, retaining missing evidence.

    Never publish a partial/quick refresh or overwrite a cache that changed
    since planning. No writes occur in refresh_temporal_index().
    """
    if (index.verification != "full" or not index.discovery_complete or
            any(i.code != "SOURCE_MISSING" for i in index.issues) or
            any(e.verification_status not in ("HASH_VERIFIED", "MISSING") for e in index.entries)):
        raise ValueError("Only a complete full refresh can publish the index")
    root, path = index.root, index.root/_INDEX_PATH

    def recheck():
        found, issues = _discover(root)
        if issues or tuple(sorted((p, s) for p, (_, s) in found.items())) != index.inventory:
            raise SourceChangedError("Tape inventory changed before index publication")
        if partition_snapshot(root, path) != index.previous_index:
            raise SourceChangedError("Temporal index changed before publication")

    recheck()
    overwrite = index.previous_index is not None
    with staged_file(root, path, overwrite=overwrite) as temporary:
        table = pa.Table.from_pylist([_entry_row(e) for e in index.entries], schema=INDEX_SCHEMA)
        pq.write_table(table, temporary, compression="zstd", write_page_checksum=True)
        staged_snapshot = partition_snapshot(root, temporary)
        if _read_index(temporary) != index.entries:
            raise ValueError("Temporal index staged readback mismatch")
        recheck()
        if partition_snapshot(root, temporary) != staged_snapshot:
            raise SourceChangedError("Staged temporal index changed after write")
        publish_staged(root, temporary, path, overwrite=overwrite)
    return path
