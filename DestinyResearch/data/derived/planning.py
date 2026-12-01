"""Read-only, explicit-scope generation planning for canonical Trades Only.

The plan is an observation, not a transaction or an execution permit that
survives arbitrary filesystem changes. The executor must recheck it.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import date as Date, datetime, timezone
from pathlib import Path
from typing import Literal, Sequence
from uuid import uuid4

import pyarrow as pa

from config import DATA_ROOT
from DestinyResearch.data.catalog import products as registered_products
from DestinyResearch.data.common.lineage import SourceStat
from DestinyResearch.data.derived.freshness import PartitionInspection, inspect_trades_partition
from DestinyResearch.data.paths import DateLike, RootLike, parse_date, product_config, product_from_contract
from DestinyResearch.tools.inventory import inventory


Mode = Literal["missing", "stale", "force"]
Verification = Literal["quick", "full"]
Action = Literal["BUILD", "REBUILD", "SKIP", "REPORT", "VERIFY", "BLOCK"]
_STAT_SCHEMA = pa.struct([
    ("device", pa.uint64()), ("inode", pa.uint64()), ("size_bytes", pa.uint64()),
    ("mtime_ns", pa.int64()), ("ctime_ns", pa.int64()),
])
_PLAN_SCHEMA = pa.schema([
    ("product", pa.string()), ("contract", pa.string()), ("partition_date", pa.string()),
    ("source_path", pa.string()), ("destination_path", pa.string()),
    ("source_stat", _STAT_SCHEMA), ("destination_stat", _STAT_SCHEMA),
    ("source_status", pa.string()), ("destination_status", pa.string()),
    ("freshness", pa.string()), ("action", pa.string()),
    ("reason_code", pa.string()), ("detail", pa.string()),
    ("source_rows", pa.uint64()), ("trade_count", pa.uint64()), ("trade_volume", pa.uint64()),
    ("recorded_sha256", pa.string()), ("verified_sha256", pa.string()),
])
_ISSUE_SCHEMA = pa.schema([
    ("severity", pa.string()), ("code", pa.string()), ("path", pa.string()),
    ("detail", pa.string()),
])
_SUMMARY_SCHEMA = pa.schema([("action", pa.string()), ("partitions", pa.int64())])
_ACTIONS = ("BUILD", "REBUILD", "SKIP", "REPORT", "VERIFY", "BLOCK")


@dataclass(frozen=True, slots=True)
class GenerationScope:
    products: tuple[str, ...]
    contracts: tuple[str, ...]
    start: Date | None
    end: Date | None
    all_products: bool
    exact_date: bool


@dataclass(frozen=True, slots=True)
class GenerationPlan:
    plan_id: str
    created_at_utc: datetime
    data_root: Path
    scope: GenerationScope
    mode: Mode
    verification: Verification
    batch_size: int
    partitions: pa.Table
    summary: pa.Table
    issues: pa.Table
    discovery_complete: bool

    @property
    def executable(self) -> bool:
        """Conservative whole-plan gate; no silent partial or unresolved plan."""
        return (self.discovery_complete and self.partitions.num_rows > 0
                and not ({"BLOCK", "VERIFY"} & set(self.partitions["action"].to_pylist())))


def planned_action(mode: Mode, inspection: PartitionInspection) -> Action:
    if mode not in ("missing", "stale", "force"):
        raise ValueError(f"Unknown generation mode: {mode}")
    if inspection.blocked or inspection.freshness is None or inspection.source_status not in (
        "FOOTER_VALID", "VERIFIED"
    ):
        return "BLOCK"
    status = inspection.freshness
    if status == "SOURCE_MISSING":
        return "BLOCK"
    if status == "MISSING":
        return "BUILD"
    if mode == "force":
        return "REBUILD"
    if mode == "missing":
        return "REPORT" if status == "INVALID" else "SKIP"
    if status == "UP_TO_DATE":
        return "SKIP"
    if status == "UNVERIFIED":
        return "VERIFY"
    if status in ("STALE", "INVALID"):
        return "REBUILD"
    raise ValueError(f"Unknown freshness status: {status}")


def _symbols(values: Sequence[str] | None, name: str) -> tuple[str, ...]:
    if values is None:
        return ()
    if isinstance(values, (str, bytes)) or not isinstance(values, Sequence):
        raise TypeError(f"{name} must be a sequence of strings")
    if not values or any(not isinstance(v, str) or not v for v in values):
        raise ValueError(f"{name} must contain nonempty strings")
    if len(set(values)) != len(values):
        raise ValueError(f"Duplicate {name}")
    return tuple(sorted(values))


def _scope(products, contracts, all_products, date, start, end) -> GenerationScope:
    p, c = _symbols(products, "products"), _symbols(contracts, "contracts")
    if type(all_products) is not bool or sum((bool(p), bool(c), all_products)) != 1:
        raise ValueError("Select exactly one of products, contracts or all_products=True")
    for product in p:
        product_config(product)
    for contract in c:
        product_from_contract(contract)
    if date is not None and (start is not None or end is not None):
        raise ValueError("Use date or start/end, not both")
    if (start is None) != (end is None):
        raise ValueError("Both start and end are required")
    lo = parse_date(date) if date is not None else parse_date(start) if start is not None else None
    hi = lo if date is not None else parse_date(end) if end is not None else None
    if lo is not None and lo > hi:
        raise ValueError("start must be <= end")
    return GenerationScope(tuple(registered_products()) if all_products else p,
                           c, lo, hi, all_products, date is not None)


def _selected(scope: GenerationScope, contract: str, day: Date) -> bool:
    return ((contract in scope.contracts if scope.contracts
             else product_from_contract(contract) in scope.products)
            and (scope.start is None or scope.start <= day <= scope.end))


def _discover(root: Path, scope: GenerationScope):
    # Explicit contract/date keys must be inspected even if absent on both sides.
    if scope.contracts and scope.exact_date:
        return {(c, scope.start) for c in scope.contracts}, [], True

    snapshot = inventory(data_root=root)
    keys = set()
    for row in snapshot.trades_parity.to_pylist():
        contract, day = row["contract"], parse_date(row["partition_date"])
        if _selected(scope, contract, day):
            keys.add((contract, day))
    # A partial traversal of either dependency tree can hide a selected key.
    # Conservatively gate discovery for the entire tree rather than infer
    # absence from skipped symlinks, permission errors, or malformed paths.
    issues = []
    complete = True
    for row in snapshot.issues.to_pylist():
        path = Path(row["path"])
        if not (path.is_relative_to("normalized") or path.is_relative_to("derived/trades")
                or path == Path("derived")):
            continue
        issues.append(row)
        if row["code"] in {"walk_error", "stat_error", "symlink_skipped",
                           "non_regular_skipped", "invalid_layer", "invalid_path"}:
            complete = False
    for row in snapshot.layers.to_pylist():
        if row["layer"] in ("normalized", "derived") and row["status"] in ("partial", "invalid"):
            complete = False
            issues.append(dict(severity="error", code="INCOMPLETE_DISCOVERY",
                               path=row["layer"], detail=row["status"]))
    if not keys:
        issues.append(dict(severity="warning", code="EMPTY_SCOPE", path=".",
                           detail="No observed canonical physical keys in scope"))
    return keys, issues, complete


def _stat(value: SourceStat | None) -> dict | None:
    if value is None:
        return None
    return dict(device=value.device, inode=value.inode, size_bytes=value.size_bytes,
                mtime_ns=value.mtime_ns, ctime_ns=value.ctime_ns)


def _row(root: Path, contract: str, day: Date, inspection: PartitionInspection, mode: Mode):
    return dict(
        product=product_from_contract(contract), contract=contract, partition_date=day.isoformat(),
        source_path=inspection.source_path.relative_to(root).as_posix(),
        destination_path=inspection.destination_path.relative_to(root).as_posix(),
        source_stat=_stat(inspection.source_stat), destination_stat=_stat(inspection.destination_stat),
        source_status=inspection.source_status, destination_status=inspection.destination_status,
        freshness=inspection.freshness, action=planned_action(mode, inspection),
        reason_code=inspection.reason_code, detail=inspection.detail,
        source_rows=inspection.source_rows, trade_count=inspection.trade_count,
        trade_volume=inspection.trade_volume, recorded_sha256=inspection.recorded_sha256,
        verified_sha256=inspection.verified_sha256,
    )


def plan_trades(
    *, products: Sequence[str] | None = None, contracts: Sequence[str] | None = None,
    all_products: bool = False, date: DateLike | None = None,
    start: DateLike | None = None, end: DateLike | None = None,
    mode: Mode = "missing", verification: Verification | None = None,
    batch_size: int = 100_000, data_root: RootLike = None,
) -> GenerationPlan:
    """Plan a read-only Trades Only run on observed physical partition keys.

    Select exactly one instrument scope. Explicit contract/date requests
    include absent keys; ranges do not synthesize calendar days. Default
    verification is full for stale mode, quick otherwise. Full verification
    reads source bytes and reconciles compatible matching tapes; it does not
    qualify a missing/stale source's event content. Quick checks never
    certify UP_TO_DATE. No file or report is written. Stop all data writers
    while planning/executing. A new plan is required after changes.
    """
    scope = _scope(products, contracts, all_products, date, start, end)
    if mode not in ("missing", "stale", "force"):
        raise ValueError("mode must be missing, stale or force")
    if verification is None:
        verification = "full" if mode == "stale" else "quick"
    if verification not in ("quick", "full"):
        raise ValueError("verification must be quick or full")
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    root = Path(data_root if data_root is not None else DATA_ROOT).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)

    keys, issues, complete = _discover(root, scope)
    rows = []
    for contract, day in sorted(keys):
        inspected = inspect_trades_partition(
            root, contract, day, full=verification == "full", batch_size=batch_size,
        )
        rows.append(_row(root, contract, day, inspected, mode))
    counts = Counter(row["action"] for row in rows)
    return GenerationPlan(
        plan_id=uuid4().hex, created_at_utc=datetime.now(timezone.utc), data_root=root,
        scope=scope, mode=mode, verification=verification, batch_size=batch_size,
        partitions=pa.Table.from_pylist(rows, schema=_PLAN_SCHEMA),
        summary=pa.Table.from_pylist(
            [dict(action=a, partitions=counts[a]) for a in _ACTIONS], schema=_SUMMARY_SCHEMA,
        ),
        issues=pa.Table.from_pylist(issues, schema=_ISSUE_SCHEMA),
        discovery_complete=complete,
    )
