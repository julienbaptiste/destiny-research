"""Read-only, explicit UTC-date and frequency planning for OHLCV.

Plan IDs bind the canonical decisions and filesystem snapshots. They are
operator approval tokens, not authentication or a substitute for rechecking
discovery. No index, output, or audit artifact is written by planning.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from datetime import date as Date, datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Sequence

import pyarrow as pa

from DestinyResearch.data.paths import DateLike, RootLike, product_from_contract
from .intervals import IntervalLike, parse_interval
from .ohlcv_freshness import FreshnessContext, OHLCVInspection, inspect_ohlcv_partition
from .ohlcv_metadata import dependency_manifest
from .planning import (
    Action, GenerationScope, Mode, Verification, _ACTIONS, _ISSUE_SCHEMA,
    _STAT_SCHEMA, _SUMMARY_SCHEMA, _scope, _selected, _stat,
)
from .temporal_index import refresh_temporal_index


_PLAN_SCHEMA = pa.schema([
    ("product", pa.string()), ("contract", pa.string()), ("utc_date", pa.string()),
    ("interval", pa.string()), ("destination_path", pa.string()),
    ("destination_stat", _STAT_SCHEMA), ("source_paths", pa.list_(pa.string())),
    ("source_dates", pa.list_(pa.string())), ("source_count", pa.int64()),
    ("dependency_manifest_json", pa.string()), ("revisions_sha256", pa.string()),
    ("recorded_revisions_sha256", pa.string()), ("source_status", pa.string()),
    ("destination_status", pa.string()), ("freshness", pa.string()),
    ("action", pa.string()), ("reason_code", pa.string()), ("detail", pa.string()),
    ("blocked", pa.bool_()),
])


@dataclass(frozen=True, slots=True)
class OHLCVPlan:
    plan_id: str
    created_at_utc: datetime
    data_root: Path
    scope: GenerationScope
    intervals: tuple[str, ...]
    mode: Mode
    verification: Verification
    batch_size: int
    partitions: pa.Table
    summary: pa.Table
    issues: pa.Table
    discovery_complete: bool
    context: FreshnessContext = field(repr=False, compare=False)

    @property
    def executable(self) -> bool:
        return (self.discovery_complete and self.partitions.num_rows > 0
                and not ({"BLOCK", "VERIFY"} & set(self.partitions["action"].to_pylist())))


def planned_ohlcv_action(mode: Mode, inspection: OHLCVInspection) -> Action:
    """Apply the OHLCV D.3 action matrix, not the legacy tape matrix."""
    if mode not in ("missing", "stale", "force"):
        raise ValueError("Invalid OHLCV generation mode")
    status = inspection.freshness
    if inspection.blocked or status is None or status == "SOURCE_MISSING":
        return "BLOCK"
    if inspection.source_status not in ("PROVISIONAL", "HASH_VERIFIED", "VERIFIED"):
        return "BLOCK"
    if status == "MISSING":
        return "BUILD"
    if mode == "force":
        return "REBUILD"
    if mode == "missing":
        return "REPORT" if status in ("STALE", "INVALID") else "SKIP"
    if status == "UP_TO_DATE":
        return "SKIP"
    if status == "UNVERIFIED":
        return "VERIFY"
    if status in ("STALE", "INVALID"):
        return "REBUILD"
    raise ValueError(f"Unknown OHLCV freshness status: {status}")


def _intervals(values: Sequence[IntervalLike]) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)) or not isinstance(values, Sequence) or not values:
        raise ValueError("Pass a nonempty sequence of explicit OHLCV intervals")
    parsed = [parse_interval(value) for value in values]
    if len({v.ns for v in parsed}) != len(parsed):
        raise ValueError("Duplicate OHLCV intervals, including aliases")
    return tuple(v.name for v in sorted(parsed, key=lambda v: v.ns))


def _keys(context: FreshnessContext, scope: GenerationScope, intervals: tuple[str, ...]):
    contracts = ({e.dependency.contract for e in context.index.entries}
                 | {e.dependency.contract for e in context.index.previous_entries}
                 | {key[0] for key in context.outputs.outputs}
                 | {i.contract for i in context.index.issues if i.contract is not None}
                 | set(scope.contracts))
    keys = set()
    for contract in contracts:
        if not (contract in scope.contracts if scope.contracts
                else product_from_contract(contract) in scope.products):
            continue
        days = set(context.target_dates(contract))
        if scope.exact_date and scope.contracts:
            days.add(scope.start)
        for day in days:
            if _selected(scope, contract, day):
                keys.update((contract, day, interval) for interval in intervals)
    return tuple(sorted(keys, key=lambda k: (k[0], k[1], parse_interval(k[2]).ns)))


def _row(root: Path, item: OHLCVInspection, mode: Mode) -> dict:
    deps = tuple(e.dependency for e in item.dependencies)
    manifest = dependency_manifest(item.contract, deps) if deps else None
    return dict(
        product=product_from_contract(item.contract), contract=item.contract,
        utc_date=item.utc_date.isoformat(), interval=item.interval,
        destination_path=item.destination_path.relative_to(root).as_posix(),
        destination_stat=_stat(item.destination_stat),
        source_paths=[d.path for d in deps], source_dates=[d.physical_date for d in deps],
        source_count=len(deps), dependency_manifest_json=manifest.canonical_json if manifest else None,
        revisions_sha256=item.current_revisions_sha256,
        recorded_revisions_sha256=item.recorded_revisions_sha256,
        source_status=item.source_status, destination_status=item.destination_status,
        freshness=item.freshness, action=planned_ohlcv_action(mode, item),
        reason_code=item.reason_code, detail=item.detail, blocked=item.blocked,
    )


def _digest(plan: OHLCVPlan) -> str:
    """Hash structured records incrementally, avoiding a large serialized plan."""
    h = hashlib.sha256()

    def add(value):
        payload = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                             allow_nan=False, default=lambda v: v.isoformat()
                             if isinstance(v, (Date, datetime)) else str(v)).encode("utf-8")
        h.update(len(payload).to_bytes(8, "big"))
        h.update(payload)

    add(dict(created_at=plan.created_at_utc, root=plan.data_root, scope=asdict(plan.scope),
             intervals=plan.intervals, mode=plan.mode, verification=plan.verification,
             batch_size=plan.batch_size, discovery_complete=plan.discovery_complete))
    idx = plan.context.index
    add(("index_snapshot", _stat(idx.previous_index), idx.verification, idx.discovery_complete))
    for relative, snapshot in idx.inventory:
        add(("source_snapshot", relative, _stat(snapshot)))
    for label, entries in (("current", idx.entries), ("previous", idx.previous_entries)):
        for entry in entries:
            add((label, asdict(entry)))
    for key, output in sorted(plan.context.outputs.outputs.items()):
        add(("output", key, _stat(output.snapshot), output.status,
             output.footer.manifest.sha256 if output.footer else None))
    for label, table in (("partitions", plan.partitions), ("issues", plan.issues),
                         ("summary", plan.summary)):
        add((label, table.num_rows))
        for batch in table.to_batches(max_chunksize=4096):
            for row in batch.to_pylist():
                add(row)
    return h.hexdigest()


def plan_ohlcv(
    *, intervals: Sequence[IntervalLike], products: Sequence[str] | None = None,
    contracts: Sequence[str] | None = None, all_products: bool = False,
    date: DateLike | None = None, start: DateLike | None = None, end: DateLike | None = None,
    mode: Mode = "missing", verification: Verification | None = None,
    batch_size: int = 100_000, data_root: RootLike = None,
) -> OHLCVPlan:
    """Observe all tape dates before applying the target UTC-date scope.

    Explicit unknown contract/date keys block instead of inventing bars.
    Previously observed dates and existing outputs remain inspection keys.
    Selected intervals are explicit; other frequencies are never auto-written.
    """
    scope = _scope(products, contracts, all_products, date, start, end)
    frequencies = _intervals(intervals)
    if mode not in ("missing", "stale", "force"):
        raise ValueError("mode must be missing, stale or force")
    verification = ("full" if mode == "stale" else "quick") if verification is None else verification
    if verification not in ("quick", "full"):
        raise ValueError("verification must be quick or full")
    index = refresh_temporal_index(data_root=data_root, verification=verification, batch_size=batch_size)
    context = FreshnessContext.from_index(index)
    keys = _keys(context, scope, frequencies)
    issues = [dict(severity="error", code=i.code, path=i.path, detail=i.detail)
              for i in (*index.issues, *context.outputs.issues)]
    # Unknown coverage with no known dates must still gate the whole plan
    # when the affected contract is in the requested instrument scope.
    unresolved = [i for i in index.issues if i.code != "SOURCE_MISSING" and
                  (i.contract is None or (i.contract in scope.contracts if scope.contracts
                   else product_from_contract(i.contract) in scope.products))]
    complete = index.discovery_complete and context.outputs.discovery_complete and not unresolved
    rows = [_row(index.root, inspect_ohlcv_partition(
        context, contract, day, interval, batch_size=batch_size), mode)
            for contract, day, interval in keys]
    if not keys:
        issues.append(dict(severity="warning", code="EMPTY_SCOPE", path=".",
                           detail="No observed or previously referenced target keys"))
    omitted = sorted({key[2] for key in context.outputs.outputs
                      if _selected(scope, key[0], key[1]) and key[2] not in frequencies})
    if omitted:
        issues.append(dict(severity="info", code="UNSELECTED_INTERVALS", path="derived/ohlcv",
                           detail="Materialized intervals outside this plan: "+", ".join(omitted)))
    counts = Counter(row["action"] for row in rows)
    plan = OHLCVPlan("", datetime.now(timezone.utc), index.root, scope, frequencies,
                     mode, verification, batch_size, pa.Table.from_pylist(rows, schema=_PLAN_SCHEMA),
                     pa.Table.from_pylist([dict(action=a, partitions=counts[a]) for a in _ACTIONS],
                                          schema=_SUMMARY_SCHEMA),
                     pa.Table.from_pylist(issues, schema=_ISSUE_SCHEMA), complete, context)
    return replace(plan, plan_id=_digest(plan))
