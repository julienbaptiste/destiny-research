"""Read-only, footer-based data lake inventory for operator notebooks.

Memory scales with file/partition metadata, never with the number of events.
Results describe observed physical files, not trading-session completeness.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import os
from pathlib import Path
import re
import shutil
import stat

import pyarrow as pa
import pyarrow.parquet as pq

from config import DATA_ROOT
from DestinyResearch.data.catalog import products
from DestinyResearch.data.derived.schemas import OHLCV_SCHEMA, TRADES_SCHEMA
from DestinyResearch.data.derived.intervals import parse_interval
from DestinyResearch.data.paths import (
    DATASETS, check_mbpn_depth, parse_date, partition_path, product_config, product_from_contract,
)
from ingestion.schema import NORMALIZED_MBO_SCHEMA, REJECTED_EVENTS_SCHEMA


_LAYERS = (
    "binaries", "raw", "normalized", "reconstructed", "derived",
    "features", "metadata", "audits", "old_normalized", "old_reconstructed",
)
_LEGACY = {"old_normalized": "mbo", "old_reconstructed": "mbp1"}
_ACTIVE = {"normalized": "mbo", "reconstructed": "mbp1", "derived/trades": "trades",
           "derived/ohlcv": "ohlcv"}
_GOOD = {"ok", "empty"}

_LAYER_SCHEMA = pa.schema([
    ("layer", pa.string()), ("status", pa.string()),
    ("files", pa.int64()), ("bytes", pa.int64()),
])
_PARTITION_SCHEMA = pa.schema([
    ("dataset", pa.string()), ("file_kind", pa.string()), ("path", pa.string()),
    ("provider", pa.string()), ("venue", pa.string()), ("product", pa.string()),
    ("contract", pa.string()), ("partition_date", pa.string()), ("interval", pa.string()),
    ("depth", pa.uint8()),
    ("bytes", pa.int64()), ("n_rows", pa.int64()), ("n_row_groups", pa.int64()),
    ("status", pa.string()), ("error", pa.string()),
])
_ISSUE_SCHEMA = pa.schema([
    ("severity", pa.string()), ("code", pa.string()),
    ("path", pa.string()), ("detail", pa.string()),
])
_PARITY_SCHEMA = pa.schema([
    ("provider", pa.string()), ("venue", pa.string()), ("product", pa.string()),
    ("contract", pa.string()), ("partition_date", pa.string()),
    ("mbo_status", pa.string()), ("mbp1_status", pa.string()),
    ("status", pa.string()),
])
_TRADES_PARITY_SCHEMA = pa.schema([
    ("provider", pa.string()), ("venue", pa.string()), ("product", pa.string()),
    ("contract", pa.string()), ("partition_date", pa.string()),
    ("mbo_status", pa.string()), ("trades_status", pa.string()),
    ("status", pa.string()),
])
_LEGACY_SCHEMA = pa.schema([
    ("layer", pa.string()), ("dataset", pa.string()), ("file_kind", pa.string()),
    ("path", pa.string()),
    ("provider", pa.string()), ("venue", pa.string()), ("product", pa.string()),
    ("contract", pa.string()), ("partition_date", pa.string()),
    ("bytes", pa.int64()), ("n_rows", pa.int64()), ("status", pa.string()),
    ("current_status", pa.string()), ("error", pa.string()),
])
_COVERAGE_FIELDS = [
    ("dataset", pa.string()), ("provider", pa.string()), ("venue", pa.string()),
    ("product", pa.string()), ("interval", pa.string()), ("depth", pa.uint8()),
]
_COVERAGE_METRICS = [
    ("contracts", pa.int64()), ("physical_dates", pa.int64()),
    ("first_date", pa.string()), ("last_date", pa.string()),
    ("partitions", pa.int64()), ("valid_footers", pa.int64()),
    ("empty_partitions", pa.int64()), ("invalid_partitions", pa.int64()),
    ("rows_in_valid_footers", pa.int64()), ("bytes", pa.int64()),
]
_COVERAGE_SCHEMA = pa.schema(_COVERAGE_FIELDS + _COVERAGE_METRICS)
_CONTRACT_SCHEMA = pa.schema(
    _COVERAGE_FIELDS + [("contract", pa.string())] + _COVERAGE_METRICS
)


@dataclass(frozen=True, slots=True)
class DataInventory:
    """One metadata-only snapshot; tables can be filtered with Arrow/DuckDB."""

    data_root: Path
    disk_total_bytes: int
    disk_used_bytes: int
    disk_free_bytes: int
    layers: pa.Table
    partitions: pa.Table
    coverage: pa.Table
    contract_coverage: pa.Table
    parity: pa.Table
    legacy: pa.Table
    issues: pa.Table
    trades_parity: pa.Table


def _relative(root: Path, path: Path) -> str:
    return path.relative_to(root).as_posix()


def _issue(issues: list[dict], root: Path, path: Path, code: str,
           detail: str, severity: str = "warning") -> None:
    issues.append(dict(severity=severity, code=code, path=_relative(root, path),
                       detail=detail))


def _files(root: Path, base: Path, issues: list[dict]):
    """Walk once without following symlinks or opening special files."""

    def onerror(exc: OSError) -> None:
        _issue(issues, root, Path(exc.filename) if exc.filename else base,
               "walk_error", str(exc), "error")

    for directory, dirs, names in os.walk(base, followlinks=False, onerror=onerror):
        parent = Path(directory)
        # Exclude symlinked directories explicitly; do not inventory another tree.
        for name in sorted(dirs):
            path = parent / name
            try:
                mode = path.lstat().st_mode
                if stat.S_ISLNK(mode):
                    dirs.remove(name)
                    _issue(issues, root, path, "symlink_skipped", "Directory symlink")
            except OSError as exc:
                dirs.remove(name)
                _issue(issues, root, path, "stat_error", str(exc), "error")
        dirs.sort()
        for name in sorted(names):
            path = parent / name
            try:
                info = path.lstat()
            except OSError as exc:
                _issue(issues, root, path, "stat_error", str(exc), "error")
                continue
            if not stat.S_ISREG(info.st_mode):
                _issue(issues, root, path, "non_regular_skipped",
                       "Symlink or special file; not followed")
                continue
            yield path, info.st_size


def _identity(root: Path, layer: str, dataset: str, path: Path,
              *, rejected: bool = False) -> dict:
    """Reuse the canonical path builder, including its registry and date rules."""
    depth = None
    if dataset == "mbpn":
        part = path.relative_to(root / "reconstructed").parts[0]
        if not re.fullmatch(r"depth=(1|5|10)", part):
            raise ValueError("Noncanonical MBP-N depth directory")
        depth = check_mbpn_depth(int(part.removeprefix("depth=")))
    suffix = "rejected" if rejected else f"mbp{depth}" if depth is not None else dataset
    match = re.fullmatch(r"(.+)_([0-9]{8})_" + re.escape(suffix) + r"\.parquet", path.name)
    if not match:
        raise ValueError("Noncanonical partition filename")
    contract, label = match.groups()
    day = parse_date(label)
    product = product_from_contract(contract)
    cfg = product_config(product)
    interval = None
    if dataset == "ohlcv":
        parts = path.relative_to(root / "derived/ohlcv").parts
        if not parts or not parts[0].startswith("interval="):
            raise ValueError("Missing canonical OHLCV interval directory")
        interval = parts[0].removeprefix("interval=")
        if parse_interval(interval).name != interval:
            raise ValueError("Noncanonical OHLCV interval directory")
    expected = partition_path(dataset, contract, day, root, interval=interval, depth=depth)
    # Map a legacy directory or rejected sidecar to its canonical identity.
    if rejected:
        expected = expected.with_name(expected.name.removesuffix("_mbo.parquet")
                                      + "_rejected.parquet")
    expected = root / layer / expected.relative_to(root / DATASETS[dataset].layer)
    if path != expected:
        raise ValueError("Partition directory, instrument registry or date mismatch")
    return dict(provider=cfg["provider"], venue=cfg["exchange"], product=product,
                contract=contract, partition_date=day.isoformat(), interval=interval, depth=depth)


def _expected_schema(dataset: str, rejected: bool, depth: int | None = None) -> pa.Schema:
    if rejected:
        return REJECTED_EVENTS_SCHEMA
    if dataset == "mbo":
        return NORMALIZED_MBO_SCHEMA
    if dataset == "trades":
        return TRADES_SCHEMA
    if dataset == "ohlcv":
        return OHLCV_SCHEMA
    if dataset == "mbpn":
        from DestinyResearch.data.derived.mbpn_core import mbpn_schema
        return mbpn_schema(depth)
    # Import only when inspecting MBP-1; do not invoke reconstruction.
    from reconstruction.build_mbp1 import MBP1_SCHEMA
    return MBP1_SCHEMA


def _inspect(root: Path, layer: str, dataset: str, path: Path, size: int,
             *, legacy: bool = False) -> dict:
    rejected = dataset == "mbo" and path.name.endswith("_rejected.parquet")
    row = dict(dataset=dataset, file_kind="rejected_sidecar" if rejected else "canonical",
               path=_relative(root, path), bytes=size)
    try:
        row.update(_identity(root, layer, dataset, path, rejected=rejected))
    except (ValueError, KeyError) as exc:
        row.update(status="invalid_path", error=str(exc))
        return row
    try:
        # Footer only: never call read_table, read_row_group or iter_batches.
        meta = pq.read_metadata(path)
        row.update(n_rows=meta.num_rows, n_row_groups=meta.num_row_groups)
        if not legacy and not meta.schema.to_arrow_schema().equals(
            _expected_schema(dataset, rejected, row.get("depth")), check_metadata=False
        ):
            row.update(status="invalid_schema", error="Canonical Arrow schema mismatch")
        else:
            if dataset == "ohlcv":
                # Local import avoids coupling the inventory traversal to planning.
                from DestinyResearch.data.derived.ohlcv_metadata import read_ohlcv_footer
                read_ohlcv_footer(meta, contract=row["contract"], utc_date=row["partition_date"],
                                  interval=row["interval"])
            if dataset == "mbpn":
                from DestinyResearch.data.derived.mbpn_freshness import read_mbpn_footer
                source = partition_path("mbo", row["contract"], row["partition_date"], root)
                read_mbpn_footer(meta, source_relative=source.relative_to(root).as_posix(),
                                 depth=row["depth"])
            row["status"] = "empty" if meta.num_rows == 0 else "ok"
    except (OSError, pa.ArrowException, ValueError) as exc:
        row.update(status="footer_error", error=str(exc))
    return row


def _key(row: dict) -> tuple:
    return tuple(row[k] for k in ("provider", "venue", "product", "contract", "partition_date"))


def _metrics(rows: list[dict]) -> dict:
    # Coverage counts physical keys, including corrupt files with known identity.
    # Row counts are restricted to readable, schema-conforming footers.
    valid = [r for r in rows if r["status"] in _GOOD]
    dates = sorted({r["partition_date"] for r in rows})
    return dict(contracts=len({r["contract"] for r in rows}), physical_dates=len(dates),
                first_date=dates[0] if dates else None, last_date=dates[-1] if dates else None,
                partitions=len(rows), valid_footers=len(valid),
                empty_partitions=sum(r["status"] == "empty" for r in rows),
                invalid_partitions=len(rows) - len(valid),
                rows_in_valid_footers=sum(r["n_rows"] for r in valid),
                bytes=sum(r["bytes"] for r in rows))


def inventory(*, data_root: str | Path | None = None) -> DataInventory:
    """Inventory configured data layers without decoding event columns.

    MBO, MBP-1, Trades Only and OHLCV footers are checked against physical schemas.
    OHLCV also checks its lineage metadata; coverage is grouped by interval and
    partition_date denotes UTC bar dates. No OHLCV physical-date parity is inferred.
    trades_parity describes observed MBO/tape keys and footer validity only;
    it is not a freshness, lineage or event-level validation result. Other
    derived datasets are counted on disk only. Legacy files are checked for
    readable footers and matching keys, not content equivalence.

    Missing root raises FileNotFoundError. Missing layers and partial traversal
    are reported; no directory is created, modified, or deleted. Sizes are
    apparent file bytes (not allocated blocks or hard-link-deduplicated sizes).
    Run with ingestion/reconstruction stopped for a consistent observation.
    """
    root = Path(data_root if data_root is not None else DATA_ROOT).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    disk = shutil.disk_usage(root)
    layers, partitions, legacy, issues = [], [], [], []
    for layer in _LAYERS:
        base = root / layer
        try:
            mode = base.lstat().st_mode
        except FileNotFoundError:
            layers.append(dict(layer=layer, status="missing", files=0, bytes=0))
            continue
        except OSError as exc:
            _issue(issues, root, base, "stat_error", str(exc), "error")
            layers.append(dict(layer=layer, status="partial", files=0, bytes=0))
            continue
        if not stat.S_ISDIR(mode):
            _issue(issues, root, base, "invalid_layer", "Not a real directory", "error")
            layers.append(dict(layer=layer, status="invalid", files=0, bytes=0))
            continue

        files = total = 0
        issue_start = len(issues)
        for path, size in _files(root, base, issues):
            files += 1
            total += size
            if path.name.endswith(".tmp"):
                _issue(issues, root, path, "temporary_file",
                       "Staging file observed; do not delete while a writer may be active")
            if path.suffix != ".parquet" or path.name.endswith(".tmp"):
                if layer in _LEGACY:
                    legacy.append(dict(layer=layer, dataset=_LEGACY[layer],
                                       file_kind="other", path=_relative(root, path),
                                       bytes=size, status="unclassified_file"))
                continue
            # Walk derived/ only once; inspect its registered dataset subtrees.
            # Keep layer capacity totals inclusive of future derived datasets.
            active_layer = layer
            if layer == "derived" and path.is_relative_to(root / "derived" / "trades"):
                active_layer = "derived/trades"
            elif layer == "derived" and path.is_relative_to(root / "derived" / "ohlcv"):
                active_layer = "derived/ohlcv"
            dataset = _ACTIVE.get(active_layer)
            if layer == "reconstructed" and path.relative_to(base).parts[0].startswith("depth="):
                dataset = "mbpn"
            if dataset is not None:
                row = _inspect(root, active_layer, dataset, path, size)
                partitions.append(row)
                if row["status"] not in _GOOD:
                    _issue(issues, root, path, row["status"], row["error"], "error")
            elif layer in _LEGACY:
                row = _inspect(root, layer, _LEGACY[layer], path, size, legacy=True)
                row["layer"] = layer
                legacy.append(row)
                if row["status"] not in _GOOD:
                    _issue(issues, root, path, "legacy_" + row["status"], row["error"])
        partial = any(r["code"] in {"walk_error", "stat_error", "symlink_skipped",
                                    "non_regular_skipped"} for r in issues[issue_start:])
        layers.append(dict(layer=layer, status="partial" if partial else "present",
                           files=files, bytes=total))

    # Unclassified root entries are not silently included in known-layer totals.
    for path in sorted(root.iterdir()):
        if path.name not in _LAYERS:
            _issue(issues, root, path, "unclassified_root_entry",
                   "Outside configured inventory layers; not traversed", "info")
    if not any(r["layer"] in _ACTIVE and r["status"] == "present" for r in layers):
        _issue(issues, root, root, "no_complete_active_layer",
               "Check data root/mount; no completely traversed active layer", "warning")

    # OHLCV has an extra interval dimension; keep legacy parity keys unchanged.
    by_dataset = {d: {} for d in _ACTIVE.values() if d != "ohlcv"}
    by_product, by_contract = defaultdict(list), defaultdict(list)
    observed_intervals = set()
    observed_depths = set()
    for row in partitions:
        if row["file_kind"] != "canonical" or "contract" not in row:
            continue
        dataset = row["dataset"]
        interval = row.get("interval")
        depth = row.get("depth")
        if dataset == "ohlcv":
            observed_intervals.add(interval)
        elif dataset == "mbpn":
            observed_depths.add(depth)
        else:
            by_dataset[dataset][_key(row)] = row
        by_product[(dataset, interval, depth, row["product"])].append(row)
        by_contract[(dataset, interval, depth, row["product"], row["contract"])].append(row)

    if not any(by_dataset.values()) and not observed_intervals and not observed_depths:
        _issue(issues, root, root, "no_canonical_partitions",
               "No canonical physical keys observed; verify the data root and mount")

    coverage, contract_coverage = [], []
    groups = [(dataset, None, None) for dataset in by_dataset]
    groups.extend(("ohlcv", interval, None) for interval in
                  sorted(observed_intervals, key=lambda value: parse_interval(value).ns))
    groups.extend(("mbpn", None, depth) for depth in sorted(observed_depths))
    for dataset, interval, depth in groups:
        for product in products():
            cfg = product_config(product)
            coverage.append(dict(dataset=dataset, interval=interval, depth=depth, provider=cfg["provider"],
                                 venue=cfg["exchange"], product=product,
                                 **_metrics(by_product[(dataset, interval, depth, product)])))
    for (dataset, interval, depth, product, contract), rows in sorted(by_contract.items()):
        cfg = product_config(product)
        contract_coverage.append(dict(dataset=dataset, interval=interval, depth=depth, provider=cfg["provider"],
                                      venue=cfg["exchange"], product=product,
                                      contract=contract, **_metrics(rows)))

    parity = []
    mbo, mbp1 = by_dataset["mbo"], by_dataset["mbp1"]
    for key in sorted(mbo.keys() | mbp1.keys()):
        left = mbo.get(key, {}).get("status", "missing")
        right = mbp1.get(key, {}).get("status", "missing")
        status = ("mbp1_only" if left == "missing" else
                  "mbo_only" if right == "missing" else
                  "paired" if left in _GOOD and right in _GOOD else "invalid_peer")
        parity.append(dict(zip(("provider", "venue", "product", "contract", "partition_date"), key),
                           mbo_status=left, mbp1_status=right, status=status))

    trades_parity = []
    trades = by_dataset["trades"]
    for key in sorted(mbo.keys() | trades.keys()):
        left = mbo.get(key, {}).get("status", "missing")
        right = trades.get(key, {}).get("status", "missing")
        status = ("trades_only" if left == "missing" else
                  "mbo_only" if right == "missing" else
                  "paired" if left in _GOOD and right in _GOOD else "invalid_peer")
        trades_parity.append(dict(
            zip(("provider", "venue", "product", "contract", "partition_date"), key),
            mbo_status=left, trades_status=right, status=status,
        ))

    for row in legacy:
        # Rejected sidecars and unknown layouts have no canonical peer claim.
        if row["file_kind"] != "canonical" or "contract" not in row:
            row["current_status"] = "not_comparable"
        else:
            row["current_status"] = by_dataset[row["dataset"]].get(_key(row), {}).get(
                "status", "missing"
            )
        # Matching key is not matching data; deletion is outside this API.

    return DataInventory(
        root, disk.total, disk.used, disk.free,
        pa.Table.from_pylist(layers, schema=_LAYER_SCHEMA),
        pa.Table.from_pylist(partitions, schema=_PARTITION_SCHEMA),
        pa.Table.from_pylist(coverage, schema=_COVERAGE_SCHEMA),
        pa.Table.from_pylist(contract_coverage, schema=_CONTRACT_SCHEMA),
        pa.Table.from_pylist(parity, schema=_PARITY_SCHEMA),
        pa.Table.from_pylist(legacy, schema=_LEGACY_SCHEMA),
        pa.Table.from_pylist(issues, schema=_ISSUE_SCHEMA),
        pa.Table.from_pylist(trades_parity, schema=_TRADES_PARITY_SCHEMA),
    )
