"""RD.2.B.3 read-only, depth-specific generation plans.

Discovery walks only the canonical MBO and requested MBP-N trees. The plan
ID binds the exact decisions and stat snapshots; it is an approval token,
not authentication or a substitute for rechecking the filesystem.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import stat
from typing import Sequence

import pyarrow as pa

from config import DATA_ROOT
from DestinyResearch.data.paths import (
    check_mbpn_depth, mbpn_partition_path, partition_path, parse_date,
    product_from_contract, product_dir, mbpn_product_dir,
)
from DestinyResearch.data.derived.mbpn_freshness import inspect_mbpn_partition
from DestinyResearch.data.derived.planning import (
    GenerationScope, _scope, _selected, _stat, _STAT_SCHEMA, _ISSUE_SCHEMA,
    _SUMMARY_SCHEMA, _ACTIONS,
)

_PLAN_SCHEMA = pa.schema([
    ("product", pa.string()), ("contract", pa.string()), ("partition_date", pa.string()),
    ("depth", pa.uint8()), ("source_path", pa.string()), ("destination_path", pa.string()),
    ("source_stat", _STAT_SCHEMA), ("destination_stat", _STAT_SCHEMA),
    ("source_status", pa.string()), ("destination_status", pa.string()),
    ("freshness", pa.string()), ("action", pa.string()), ("reason_code", pa.string()),
    ("detail", pa.string()), ("blocked", pa.bool_()), ("source_rows", pa.uint64()),
    ("snapshots", pa.uint64()), ("recorded_sha256", pa.string()),
    ("verified_sha256", pa.string()),
])


@dataclass(frozen=True, slots=True)
class MBPNPlan:
    plan_id: str
    created_at_utc: datetime
    data_root: Path
    scope: GenerationScope
    depths: tuple[int, ...]
    mode: str
    verification: str
    batch_size: int
    partitions: pa.Table
    summary: pa.Table
    issues: pa.Table
    discovery_complete: bool

    @property
    def executable(self) -> bool:
        return (self.discovery_complete and self.partitions.num_rows > 0
                and not ({"BLOCK", "VERIFY"} & set(self.partitions["action"].to_pylist())))


def _depths(values: Sequence[int]) -> tuple[int, ...]:
    if isinstance(values, (str, bytes)) or not isinstance(values, Sequence) or not values:
        raise ValueError("Pass a nonempty sequence of explicit MBP-N depths")
    checked = tuple(check_mbpn_depth(n) for n in values)
    if len(set(checked)) != len(checked):
        raise ValueError("Duplicate MBP-N depths")
    return tuple(sorted(checked))


def planned_mbpn_action(mode, inspection):
    """Missing mode reports known defects; stale mode requires verified decisions."""
    if mode not in ("missing", "stale", "force"):
        raise ValueError("Invalid MBP-N generation mode")
    status = inspection.freshness
    if (inspection.blocked or status is None or status == "SOURCE_MISSING" or
            inspection.source_status not in ("FOOTER_VALID", "VERIFIED")):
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
    raise ValueError(f"Unknown MBP-N freshness status: {status}")


def _discover(root: Path, scope: GenerationScope, depths: tuple[int, ...]):
    """Discover canonical physical keys without opening any event pages.

    Explicit contract/date includes missing keys. Ranges include observed
    source keys and orphan outputs at their actual requested depth only.
    Reject incomplete/unsafe discovery rather than infer an empty universe.
    """
    if scope.contracts and scope.exact_date:
        return {(c, scope.start, n) for c in scope.contracts for n in depths}, [], True
    keys = set()
    issues = []
    complete = True

    def issue(path, code, detail):
        nonlocal complete
        complete = False
        issues.append(dict(severity="error", code=code, path=path.relative_to(root).as_posix(),
                           detail=str(detail)))

    def walk(base, depth):
        current = root
        # Reject symlinks at every directory component, including ancestors.
        for part in base.relative_to(root).parts:
            current = current / part
            try:
                mode = current.lstat().st_mode
            except FileNotFoundError:
                return
            except OSError as exc:
                issue(current, "stat_error", exc)
                return
            if not stat.S_ISDIR(mode):
                issue(current, "invalid_path", "Not a real directory")
                return

        def onerror(exc):
            issue(Path(exc.filename) if exc.filename else base, "walk_error", exc)

        suffix = "mbo" if depth is None else f"mbp{depth}"
        for directory, dirs, names in os.walk(base, followlinks=False, onerror=onerror):
            parent = Path(directory)
            for name in sorted(dirs):
                path = parent / name
                try:
                    if not stat.S_ISDIR(path.lstat().st_mode):
                        raise ValueError("Not a real directory")
                except (OSError, ValueError) as exc:
                    dirs.remove(name)
                    issue(path, "invalid_path", exc)
            dirs.sort()
            for name in sorted(names):
                path = parent / name
                if depth is None and name.endswith("_rejected.parquet"):
                    continue
                if not name.endswith(".parquet"):
                    continue
                try:
                    if not stat.S_ISREG(path.lstat().st_mode):
                        raise ValueError("Not a regular file")
                    match = re.fullmatch(r"(.+)_([0-9]{8})_" + suffix + r"\.parquet", name)
                    if match is None:
                        raise ValueError("Noncanonical partition filename")
                    contract, label = match.groups()
                    day = parse_date(label)
                    expected = (partition_path("mbo", contract, day, root) if depth is None
                                else mbpn_partition_path(contract, day, depth, root))
                    if path != expected:
                        raise ValueError("Noncanonical partition identity")
                    if _selected(scope, contract, day):
                        keys.update((contract, day, n) for n in
                                    (depths if depth is None else (depth,)))
                except (OSError, ValueError) as exc:
                    issue(path, "invalid_path", exc)

    # Scope traversal to the requested product/contract subtrees. Do not
    # depend on inventory of unrelated derived datasets or legacy MBP-1.
    symbols = scope.contracts or scope.products
    for symbol in symbols:
        product = product_from_contract(symbol) if scope.contracts else symbol
        for depth in (None, *depths):
            base = (product_dir("mbo", product, root) if depth is None
                    else mbpn_product_dir(product, depth, root))
            if scope.contracts:
                base = base / f"contract={symbol}"
            walk(base, depth)
    if not keys:
        issues.append(dict(severity="warning", code="EMPTY_SCOPE", path=".",
                           detail="No observed canonical physical keys in scope"))
    return keys, issues, complete


def _digest(plan: MBPNPlan) -> str:
    h = hashlib.sha256()

    def add(value):
        payload = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False,
                             default=str).encode("utf-8")
        h.update(len(payload).to_bytes(8, "big"))
        h.update(payload)

    add(dict(dataset="mbpn", created_at=plan.created_at_utc, root=plan.data_root,
             scope=asdict(plan.scope), depths=plan.depths, mode=plan.mode,
             verification=plan.verification, batch_size=plan.batch_size,
             discovery_complete=plan.discovery_complete))
    for label, table in (("partitions", plan.partitions), ("summary", plan.summary),
                         ("issues", plan.issues)):
        add((label, str(table.schema), table.num_rows))
        for batch in table.to_batches(max_chunksize=1024):
            for row in batch.to_pylist():
                add(row)
    return h.hexdigest()


def plan_mbpn(*, depths, products=None, contracts=None, all_products=False,
              date=None, start=None, end=None, mode="missing", verification=None,
              batch_size=20_000, data_root=None) -> MBPNPlan:
    """Plan explicit depths on observed physical keys; never generate data.

    Default verification is full for stale mode, quick otherwise. Ranges do
    not invent missing dates. Full exact replay applies to existing matching
    revisions; BUILD still validates every source row during reconstruction.
    """
    depths = _depths(depths)
    scope = _scope(products, contracts, all_products, date, start, end)
    if mode not in ("missing", "stale", "force"):
        raise ValueError("mode must be missing, stale or force")
    if verification is None:
        verification = "full" if mode == "stale" else "quick"
    if verification not in ("quick", "full"):
        raise ValueError("verification must be quick or full")
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    root = Path(DATA_ROOT if data_root is None else data_root).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    keys, issues, complete = _discover(root, scope, depths)
    rows = []
    for contract, day, depth in sorted(keys):
        item = inspect_mbpn_partition(root, contract, day, depth,
                                     full=verification == "full", batch_size=batch_size)
        rows.append(dict(
            product=product_from_contract(contract), contract=contract,
            partition_date=day.isoformat(), depth=depth,
            source_path=item.source_path.relative_to(root).as_posix(),
            destination_path=item.destination_path.relative_to(root).as_posix(),
            source_stat=_stat(item.source_stat), destination_stat=_stat(item.destination_stat),
            source_status=item.source_status, destination_status=item.destination_status,
            freshness=item.freshness, action=planned_mbpn_action(mode, item),
            reason_code=item.reason_code, detail=item.detail, blocked=item.blocked,
            source_rows=item.source_rows, snapshots=item.snapshots,
            recorded_sha256=item.recorded_sha256, verified_sha256=item.verified_sha256,
        ))
    counts = Counter(row["action"] for row in rows)
    plan = MBPNPlan("", datetime.now(timezone.utc), root, scope, depths, mode,
                    verification, batch_size, pa.Table.from_pylist(rows, schema=_PLAN_SCHEMA),
                    pa.Table.from_pylist([dict(action=a, partitions=counts[a]) for a in _ACTIONS],
                                         schema=_SUMMARY_SCHEMA),
                    pa.Table.from_pylist(issues, schema=_ISSUE_SCHEMA), complete)
    return replace(plan, plan_id=_digest(plan))
