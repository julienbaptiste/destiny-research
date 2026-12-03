"""RD.3.C.1 read-only corpus temporal diagnostics and proposed canary manifest.

Reuse the operational full temporal index for exploratory selection only.
RD.3.C.2 must independently rediscover and qualify sources and bars. No
generation, index publication, or report file writes. JSON on stdout.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import date, datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np
import pyarrow.parquet as pq

from config import DATA_ROOT
from DestinyResearch.data.common.atomic import check_partition_path
from DestinyResearch.data.common.lineage import (
    assert_source_unchanged, assert_source_path_unchanged, fingerprint_source,
)
from DestinyResearch.data.derived.build_trades import partition_snapshot, _peak_rss_bytes
from DestinyResearch.data.derived.temporal_index import refresh_temporal_index, _discover
from DestinyResearch.data.paths import parse_date


BASELINES = (
    ("ESZ25", "2025-10-01", 363275),
    ("FESXM25", "2025-05-02", 150980),
    ("HSIG26", "2026-02-03", 125806),
    ("MHIG26", "2026-02-03", 102617),
    ("FDAXM25", "2025-05-02", 32218),
    ("NKDM25", "2025-04-07", 22137),
    ("FSMIM25", "2025-05-23", 17825),
    ("NIYU25", "2025-06-16", 9726),
    ("MCHH26", "2026-02-10", 247),
    ("HHIM26", "2026-02-27", 4),
    ("FSMIM25", "2025-05-29", 0),
)
INTERVALS = ("1s", "1m", "1d")
EPOCH = date(1970, 1, 1)
DAY_NS = 86_400_000_000_000


def _date(value):
    return date.fromordinal(EPOCH.toordinal()+value//DAY_NS)


def _require(condition, detail):
    if not condition:
        raise ValueError(detail)


def _target_catalog(index):
    """Expand conservative bounds only over known target dates, never gaps."""
    grouped = defaultdict(list)
    for entry in index.entries:
        grouped[entry.dependency.contract].append(entry)
    targets = {}
    for contract, entries in sorted(grouped.items()):
        days = index.expected_dates(contract)
        for day in days:
            targets[contract, day] = []
        for entry in entries:
            anchor = parse_date(entry.dependency.physical_date)
            selected = {anchor}
            if entry.min_ts_event is not None:
                low, high = _date(entry.min_ts_event), _date(entry.max_ts_event)
                selected.update(days[bisect_left(days, low):bisect_right(days, high)])
            for day in selected:
                targets[contract, day].append(entry)
    return targets


def _profile(entries, targets):
    """Metadata-level workload and coverage; no eligibility filtering."""
    groups = defaultdict(list)
    for entry in entries:
        groups[entry.dependency.product].append(entry)
    result = {}
    for product, records in sorted(groups.items()):
        offsets = Counter()
        for e in records:
            physical = parse_date(e.dependency.physical_date)
            # Counts tape/date associations, not prints.
            offsets.update((d-physical).days for d in e.observed_utc_dates)
        keys = [k for k, deps in targets.items() if deps[0].dependency.product == product]
        result[product] = dict(
            provider=records[0].dependency.provider, tapes=len(records),
            prints=sum(e.dependency.row_count for e in records),
            bytes=sum(e.dependency.size_bytes for e in records),
            empty_tapes=sum(e.dependency.row_count == 0 for e in records),
            cross_label_tapes=sum(any(d.isoformat() != e.dependency.physical_date
                                      for d in e.observed_utc_dates) for e in records),
            multi_event_date_tapes=sum(len(e.observed_utc_dates) > 1 for e in records),
            tape_date_offset_counts={str(k): v for k,v in sorted(offsets.items())},
            max_abs_offset_days=max(map(abs, offsets), default=0),
            expected_utc_keys=len(keys),
            multi_dependency_keys=sum(len(targets[k]) > 1 for k in keys),
            multi_contributing_keys=sum(sum(k[1] in e.observed_utc_dates
                                            for e in targets[k]) > 1 for k in keys),
            anchor_only_keys=sum(not any(k[1] in e.observed_utc_dates
                                         for e in targets[k]) for k in keys),
        )
    return result


def _select(index, targets, baselines):
    selected = defaultdict(set)
    baseline_results = []
    by_key = {(e.dependency.contract, e.dependency.physical_date): e
              for e in index.entries}
    for contract, physical, expected_count in baselines:
        e = by_key.get((contract, physical))
        _require(e is not None, f"Missing RD.5.C baseline: {contract} {physical}")
        _require(e.dependency.row_count == expected_count,
                 f"RD.5.C baseline row count changed: {contract} {physical}")
        days = sorted({parse_date(physical), *e.observed_utc_dates})
        baseline_results.append(dict(contract=contract, physical_date=physical,
                                     prints=expected_count, sha256=e.dependency.sha256,
                                     utc_dates=[d.isoformat() for d in days]))
        for day in days:
            selected[contract, day].add("rd5c_baseline:"+physical)

    # Pick a deterministic best candidate per provider for each stress class.
    # Workload scores use full tape row counts, not actual target-day counts.
    best = {}
    for key, deps in targets.items():
        day = key[1]
        contributors = [e for e in deps if day in e.observed_utc_dates]
        if not contributors:
            continue
        provider = deps[0].dependency.provider
        workload = sum(e.dependency.row_count for e in deps)
        offset = max(abs((day-parse_date(e.dependency.physical_date)).days)
                     for e in contributors)
        categories = []
        if len(contributors) > 1:
            categories.append(("multi_source", (len(contributors), workload)))
        if any(len(e.observed_utc_dates) > 1 for e in contributors):
            categories.append(("multi_utc_date", (offset, workload)))
        if offset:
            categories.append(("cross_label", (offset, workload)))
        for category, score in categories:
            group = provider, category
            previous = best.get(group)
            if previous is None or score > previous[0] or (score == previous[0] and key < previous[1]):
                best[group] = score, key
    stress = []
    providers = sorted({e.dependency.provider for e in index.entries})
    for provider in providers:
        for category in ("multi_source", "multi_utc_date", "cross_label"):
            candidate = best.get((provider, category))
            if candidate is None:
                stress.append(dict(provider=provider, category=category, status="NOT_OBSERVED"))
            else:
                _, key = candidate
                selected[key].add(f"{provider}:{category}")
                stress.append(dict(provider=provider, category=category, status="SELECTED",
                                   contract=key[0], utc_date=key[1].isoformat()))

    # Supplement the historically sparse HHI/MCH baseline with the highest
    # observed print-count tape, if it is more active. This is not a front rule.
    for product in ("HHI", "MCH"):
        candidates = [e for e in index.entries if e.dependency.product == product]
        if not candidates:
            continue
        e = min(candidates, key=lambda e: (-e.dependency.row_count, e.dependency.key))
        baseline_max = max((count for contract, day, count in baselines
                            if by_key[contract, day].dependency.product == product), default=0)
        if e.dependency.row_count > baseline_max:
            for day in sorted({parse_date(e.dependency.physical_date), *e.observed_utc_dates}):
                selected[e.dependency.contract, day].add("active_sparse_product:"+product)
    return selected, baseline_results, stress


def _counts(root, entry, batch_size):
    """Rescan selected dependency timestamps once for exact day counts."""
    dep = entry.dependency
    path = root/dep.path
    check_partition_path(root, path, allow_missing=False)
    counts = Counter()
    with path.open("rb") as handle:
        fp = fingerprint_source(path, handle, data_root=root)
        _require(fp.stat == entry.snapshot and fp.sha256 == dep.sha256,
                 f"Selected dependency changed: {dep.path}")
        with pq.ParquetFile(handle, page_checksum_verification=True) as reader:
            for batch in reader.iter_batches(columns=["ts_event"], batch_size=batch_size,
                                             use_threads=False):
                events = batch.column(0)
                _require(not events.null_count, f"Null event clock: {dep.path}")
                days, n = np.unique(events.to_numpy(zero_copy_only=True)//np.uint64(DAY_NS),
                                    return_counts=True)
                counts.update({_date(int(d)*DAY_NS): int(c) for d,c in zip(days,n)})
        assert_source_unchanged(path, handle, fp)
    assert_source_path_unchanged(path, fp)
    _require(sum(counts.values()) == dep.row_count
             and tuple(sorted(counts)) == entry.observed_utc_dates,
             f"Selected dependency coverage mismatch: {dep.path}")
    return counts


def diagnose(root, *, batch_size=100_000, baselines=BASELINES):
    """Return one bounded metadata report; fail closed on unresolved discovery."""
    started = time.perf_counter()
    report = dict(status="FAIL", data_root=str(root), intervals=list(INTERVALS),
                  batch_size=batch_size, scope="observed Trades Only corpus",
                  independent_qualification=False, started_at_utc=datetime.now(timezone.utc).isoformat())
    try:
        index = refresh_temporal_index(data_root=root, verification="full", batch_size=batch_size)
        report["data_root"] = str(index.root)
        report["discovery_seconds"] = time.perf_counter()-started
        report["discovery_complete"] = index.discovery_complete
        report["issues"] = [asdict(i) for i in index.issues]
        _require(index.discovery_complete and not index.issues and index.entries,
                 "Incomplete, empty or unresolved Trades Only corpus")
        _require(all(e.verification_status == "HASH_VERIFIED" for e in index.entries),
                 "Unverified temporal entry")
        targets = _target_catalog(index)
        report["by_product"] = _profile(index.entries, targets)
        report["corpus"] = dict(tapes=len(index.entries),
                                prints=sum(e.dependency.row_count for e in index.entries),
                                bytes=sum(e.dependency.size_bytes for e in index.entries),
                                contracts=len({e.dependency.contract for e in index.entries}),
                                expected_utc_keys=len(targets),
                                expected_partitions=len(targets)*len(INTERVALS))
        selected, baseline_results, stress = _select(index, targets, baselines)
        report["baselines"] = baseline_results
        report["stress_selection"] = stress
        _require(bool(selected), "No selected canary keys")
        used = {e.dependency.path: e for k in selected for e in targets[k]}
        counts = {path: _counts(index.root, entry, batch_size)
                  for path, entry in sorted(used.items())}
        canaries = []
        for (contract, day), reasons in sorted(selected.items()):
            deps = targets[contract, day]
            # Compare the exploratory catalog with the production resolution.
            # Neither constitutes independent RD.3.C.2 qualification.
            _require(tuple(deps) == index.resolve(contract, day), "Target catalog mismatch")
            dependencies = [
                dict(path=e.dependency.path, physical_date=e.dependency.physical_date,
                     sha256=e.dependency.sha256, tape_rows=e.dependency.row_count,
                     target_prints=counts[e.dependency.path].get(day, 0),
                     physical_anchor=e.dependency.physical_date == day.isoformat(),
                     min_ts_event=e.min_ts_event, max_ts_event=e.max_ts_event)
                for e in deps]
            canaries.append(dict(contract=contract, utc_date=day.isoformat(),
                                product=deps[0].dependency.product,
                                provider=deps[0].dependency.provider,
                                reasons=sorted(reasons), intervals=list(INTERVALS),
                                dependency_count=len(deps),
                                contributing_tapes=sum(d["target_prints"] > 0 for d in dependencies),
                                target_prints=sum(d["target_prints"] for d in dependencies),
                                dependencies=dependencies))
        # Recheck the entire source inventory and the index snapshot. No lock:
        # upstream writers must remain stopped throughout the campaign.
        found, issues = _discover(index.root)
        _require(not issues and tuple(sorted((p,s) for p,(_,s) in found.items())) == index.inventory,
                 "Tape inventory changed during diagnostic")
        _require(partition_snapshot(index.root, index.root/"audits/manifests/trades_temporal_index.parquet")
                 == index.previous_index, "Temporal index changed during diagnostic")
        report.update(canaries=canaries, selected_utc_keys=len(canaries),
                      selected_partitions=len(canaries)*len(INTERVALS),
                      selected_unique_tapes=len(used), status="PASS")
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
    report["elapsed_seconds"] = time.perf_counter()-started
    report["peak_rss_bytes"] = _peak_rss_bytes()
    report["ended_at_utc"] = datetime.now(timezone.utc).isoformat()
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=DATA_ROOT)
    parser.add_argument("--batch-size", type=int, default=100_000)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 1_000_000:
        parser.error("Require 1..1000000 batch rows")
    print("[RD.3.C.1] Full read-only tape discovery and canary selection", file=sys.stderr, flush=True)
    report = diagnose(args.data_root, batch_size=args.batch_size)
    # Record actual checkout, including dirty state, without requiring a
    # qualified generator identity for this exploratory read-only diagnostic.
    repo = Path(__file__).resolve().parents[2]
    report["git_commit"] = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
    report["git_dirty"] = bool(subprocess.check_output(
        ["git", "status", "--porcelain"], cwd=repo, text=True).strip())
    print(json.dumps(report, indent=2, sort_keys=True, allow_nan=False))
    print(f"[RD.3.C.1] {report['status']}", file=sys.stderr)
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
