"""RD.3.B.6 operational qualification on isolated synthetic Trades Only tapes.

Run in a fresh Python process from a clean Git checkout. All tapes, bars,
indexes, and audit artifacts live in a unique TemporaryDirectory. No real
DATA_ROOT access, external report writes, or transitive MBO qualification.
Print a JSON evidence report on success; raise and exit nonzero on failure.
"""
from __future__ import annotations

import argparse
from fractions import Fraction
import hashlib
from itertools import groupby, zip_longest
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pyarrow.parquet as pq

import DestinyResearch as dr
from DestinyResearch.data.derived import build_ohlcv as builder
from DestinyResearch.data.derived.build_trades import BuildPreconditionError
from DestinyResearch.data.paths import partition_path
from benchmark_ohlcv import CONTRACT, DAY, NEXT, RSS_TARGET, _write_tape


FREQUENCIES = ("1s", "1m", "1d")
WIDTHS = {"1s": 10**9, "1m": 60*10**9, "1d": 86400*10**9}
LATE_ANCHOR = "2025-11-15"
ADDITIVE = ("volume", "n_trades", "price_size_sum", "buy_volume", "sell_volume",
            "unknown_volume", "n_unreliable_ts_recv")
LATE_FIELDS = ("n_late_trades", "late_volume")


def require(condition, detail):
    if not condition:
        raise RuntimeError(f"OHLCV qualification failed: {detail}")


def snapshot(root):
    """Metadata-only guard; deliberately ignore atime changes from reads."""
    result = {}
    for path in root.rglob("*"):
        st = path.stat()
        result[path.relative_to(root).as_posix()] = (
            st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
    return result


def file_digest(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024*1024), b""):
            digest.update(chunk)
    st = path.stat()
    return digest.hexdigest(), st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def outputs(root):
    return {path.relative_to(root).as_posix(): file_digest(path)
            for path in (root/"derived"/"ohlcv").rglob("*.parquet")}


def expected_actions(days, action):
    return {(day, interval): action for day in days for interval in FREQUENCIES}


def row_actions(plan):
    return {(r["utc_date"], r["interval"]): r["action"]
            for r in plan.partitions.to_pylist()}


def same_unwritten(before, after, plan, report):
    """Check all previously materialized outputs not known to be published."""
    published = {r["destination_path"] for r in report.partitions.to_pylist()
                 if r["outcome"] == "PUBLISHED"}
    planned = {r["destination_path"] for r in plan.partitions.to_pylist()}
    require(published <= planned, "unapproved publication")
    require(set(after) == set(before) | published, "unapproved output creation/removal")
    require(all(after[path] == state for path, state in before.items()
                if path not in published), "nonpublished output changed")


def audit(plan, report):
    directory = report.report_dir
    require(directory.is_relative_to(plan.data_root/"audits"/"generation"/"ohlcv"),
            "audit directory escaped synthetic root")
    require(not report.audit_errors, "audit errors")
    require(json.loads((directory/"summary.json").read_text()) == report.summary,
            "persisted summary mismatch")
    initial = json.loads((directory/"run.json").read_text())
    require(initial["plan_id"] == plan.plan_id and initial["run_id"] == report.run_id,
            "audit identity mismatch")
    for filename, table in (("plan.parquet", plan.partitions),
                            ("plan_issues.parquet", plan.issues),
                            ("partitions.parquet", report.partitions)):
        with pq.ParquetFile(directory/filename) as reader:
            require(reader.read().equals(table, check_metadata=False),
                    f"persisted {filename} mismatch")
    events = [json.loads(line) for line in (directory/"events.jsonl").read_text().splitlines()]
    starts = [(r["contract"], r["utc_date"], r["interval"])
              for r in events if r["event"] == "START"]
    ends = [(r["contract"], r["utc_date"], r["interval"])
            for r in events if r["event"] == "OUTCOME"]
    require(starts == ends and len(starts) == report.summary["processed"],
            "unpaired or duplicate audit events")
    require(len(starts) == len(set(starts)), "duplicate execution keys")
    require(not list(plan.data_root.rglob("*.tmp")), "staging files left behind")


def scan_rows(root, day, interval, batch_size):
    """A single partition is canonically sorted; check that explicitly."""
    previous = -1
    width = WIDTHS[interval]
    with dr.scan("ohlcv", CONTRACT, date=day, interval=interval, data_root=root,
                 batch_size=batch_size) as reader:
        for batch in reader:
            for row in batch.to_pylist():
                start = row["ts_start"]
                require(start > previous and start % width == 0
                        and row["ts_end"] == start+width, "invalid bar order or duration")
                previous = start
                yield row


def reaggregate(rows, width):
    """Independent streaming reaggregation of sorted bars; no production helpers."""
    for start, children in groupby(rows, key=lambda row: row["ts_start"]//width*width):
        result = {k: 0 for k in ADDITIVE+LATE_FIELDS}
        result.update(ts_start=start, ts_end=start+width, max_ts_recv=0)
        first = True
        for child in children:
            require(child["ts_end"] <= start+width, "child crosses coarse bucket")
            if first:
                result.update(open=child["open"], high=child["high"], low=child["low"])
                first = False
            result["close"] = child["close"]
            result["high"] = max(result["high"], child["high"])
            result["low"] = min(result["low"], child["low"])
            result["max_ts_recv"] = max(result["max_ts_recv"], child["max_ts_recv"])
            for name in ADDITIVE+LATE_FIELDS:
                # Decimal arithmetic is not needed for integral price-size sums.
                result[name] += int(child[name])
        require(result["volume"] > 0, "zero-volume aggregate")
        result["vwap"] = round(Fraction(result["price_size_sum"], result["volume"]))
        yield result


def cross_frequency(root, days, batch_size):
    """Check 15 exact fields and monotone lateness for each nested frequency."""
    started = time.perf_counter()
    comparisons = []
    for day in days:
        for fine, coarse in (("1s", "1m"), ("1m", "1d")):
            count = 0
            expected = reaggregate(scan_rows(root, day, fine, batch_size), WIDTHS[coarse])
            actual = scan_rows(root, day, coarse, batch_size)
            try:
                for left, right in zip_longest(expected, actual):
                    require(left is not None and right is not None,
                            f"missing/extra coarse bar {day} {fine}->{coarse}")
                    for field, value in left.items():
                        if field in LATE_FIELDS:
                            # A later bucket end cannot make additional prints late.
                            require(0 <= right[field] <= value,
                                    f"late metric increased: {day} {field}")
                        else:
                            require(value == right[field],
                                    f"cross-frequency mismatch {day} {fine}->{coarse} {field}")
                    count += 1
            finally:
                expected.close()
                actual.close()
            comparisons.append(dict(utc_date=day, fine=fine, coarse=coarse, bars=count))
    return dict(elapsed_seconds=time.perf_counter()-started, comparisons=comparisons)


class Scenario:
    def __init__(self, root, batch_size):
        self.root = root
        self.batch_size = batch_size
        self.stages = []

    def plan(self, name, *, mode="stale", **kwargs):
        print(f"[qualify] {name}: planning", file=sys.stderr, flush=True)
        before = snapshot(self.root)
        started = time.perf_counter()
        plan = dr.plan_ohlcv(contracts=[CONTRACT], intervals=FREQUENCIES,
                            mode=mode, verification="full", batch_size=self.batch_size,
                            data_root=self.root, **kwargs)
        elapsed = time.perf_counter()-started
        require(snapshot(self.root) == before, f"{name}: planning wrote files")
        stage = dict(name=name, plan_id=plan.plan_id, planning_seconds=elapsed,
                     executable=plan.executable, actions=plan.summary.to_pylist())
        self.stages.append(stage)
        return plan

    def execute(self, plan, *, status="COMPLETED", published, skipped=0):
        require(plan.executable, "expected executable plan")
        print(f"[qualify] {self.stages[-1]['name']}: executing", file=sys.stderr, flush=True)
        before = outputs(self.root)
        started = time.perf_counter()
        report = dr.execute_ohlcv_plan(plan, confirm_plan_id=plan.plan_id, progress=False)
        elapsed = time.perf_counter()-started
        require(report.status == status, f"run status {report.status}, expected {status}")
        require(report.summary["published"] == published and report.summary["skipped"] == skipped,
                "unexpected publish/skip counts")
        require(report.summary["metrics_complete"], "incomplete publication metrics")
        require(report.summary["unique_population_consistent"], "inconsistent unique populations")
        same_unwritten(before, outputs(self.root), plan, report)
        audit(plan, report)
        metrics = {k: v for k,v in report.summary.items()
                   if k not in ("by_product", "by_contract", "by_interval")}
        self.stages[-1].update(execution_seconds=elapsed, run_id=report.run_id,
                               metrics=metrics)
        return report

    def refuse(self, plan, *, error):
        before = snapshot(self.root)
        try:
            dr.execute_ohlcv_plan(plan, confirm_plan_id=plan.plan_id, progress=False)
        except error as exc:
            self.stages[-1]["refusal"] = f"{type(exc).__name__}: {exc}"
        else:
            raise RuntimeError("OHLCV qualification failed: invalid approval accepted")
        require(snapshot(self.root) == before, "refused plan wrote files")


def excluded_count(rows, batch_size):
    # The independent fixture sets F_SNAPSHOT every 251 rows within a batch.
    return sum((min(batch_size, rows-offset)+250)//251
               for offset in range(0, rows, batch_size))


def qualify(root, rows, batch_size, seed):
    started = time.perf_counter()
    first = rows//2
    second = rows-first
    late_rows = max(1, rows//20)
    _write_tape(root, DAY, first, batch_size, seed)
    _write_tape(root, NEXT, second, batch_size, seed+1)
    fixture_seconds = time.perf_counter()-started
    scenario = Scenario(root, batch_size)
    # Both physical tapes contain events on DAY; NEXT is an empty anchor.
    initial = scenario.plan("initial_build", mode="missing")
    require(row_actions(initial) == expected_actions((DAY, NEXT), "BUILD"),
            "initial UTC coverage")
    report = scenario.execute(initial, published=6)
    pop = report.summary["unique_target_population"]
    excluded = excluded_count(first, batch_size)+excluded_count(second, batch_size)
    require(report.summary["unique_tape_rows"] == rows
            and pop["target"]["count"] == rows
            and pop["excluded"]["count"] == excluded
            and pop["eligible"]["count"] == rows-excluded,
            "initial exact population")
    for interval in FREQUENCIES:
        require(dr.read("ohlcv", CONTRACT, date=NEXT, interval=interval,
                        data_root=root).num_rows == 0, "empty anchor lost")
    scenario.stages[-1]["cross_frequency"] = cross_frequency(root, (DAY, NEXT), batch_size)

    repeat = scenario.plan("idempotent_full")
    require(row_actions(repeat) == expected_actions((DAY, NEXT), "SKIP"), "no-op plan")
    scenario.execute(repeat, published=0, skipped=6)

    # Touching a tape invalidates an approved stat snapshot, but not the
    # semantic freshness of bars after a new full verification.
    old_plan = scenario.plan("approved_snapshot_changed")
    source = partition_path("trades", CONTRACT, DAY, root)
    st = source.stat()
    os.utime(source, ns=(st.st_atime_ns, st.st_mtime_ns+1_000_000_000))
    scenario.refuse(old_plan, error=BuildPreconditionError)
    touched = scenario.plan("stat_only_revision")
    require(row_actions(touched) == expected_actions((DAY, NEXT), "SKIP"),
            "stat-only change triggered rebuild")
    scenario.execute(touched, published=0, skipped=6)

    _write_tape(root, DAY, first, batch_size, seed+2)
    changed = scenario.plan("modified_tape")
    require(row_actions(changed) == (expected_actions((DAY,), "REBUILD")
            | expected_actions((NEXT,), "SKIP")), "modified tape affected wrong targets")
    scenario.execute(changed, published=3, skipped=3)

    # A distant physical tape with events on the original UTC date must be
    # discovered without an arbitrary adjacent-day lookback.
    _write_tape(root, LATE_ANCHOR, late_rows, batch_size, seed+3)
    late = scenario.plan("new_distant_tape")
    require(row_actions(late) == (expected_actions((DAY,), "REBUILD")
            | expected_actions((NEXT,), "SKIP")
            | expected_actions((LATE_ANCHOR,), "BUILD")), "late dependency coverage")
    report = scenario.execute(late, published=6, skipped=3)
    require(report.summary["unique_tape_rows"] == rows+late_rows,
            "unique input population after late arrival")

    # Retain missing evidence from the persisted index and output lineage.
    held = root/"held-tape.bin"
    source.rename(held)
    try:
        missing = scenario.plan("missing_known_dependency")
        actions = row_actions(missing)
        require(not missing.executable and all(actions[(DAY, i)] == "BLOCK"
                for i in FREQUENCIES), "missing tape did not block affected bars")
        scenario.refuse(missing, error=ValueError)
    finally:
        held.rename(source)

    # Create stale bars, then inject interruption inside the second staged
    # validation. The first publication remains; the second retains its old
    # destination and reports UNKNOWN, the remaining keys are not attempted.
    _write_tape(root, DAY, first, batch_size, seed+4)
    interrupted = scenario.plan("interruption_after_first_publication")
    validate = builder.validate_staged_ohlcv
    calls = 0

    def interrupt_second(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise KeyboardInterrupt("synthetic staged-validation interruption")
        return validate(*args, **kwargs)

    with patch.object(builder, "validate_staged_ohlcv", interrupt_second):
        report = scenario.execute(interrupted, status="INTERRUPTED", published=1)
    require(report.partitions["outcome"].to_pylist() ==
            ["PUBLISHED", "UNKNOWN"]+["NOT_RUN"]*7, "interruption outcome taxonomy")
    require(calls == 2, "interruption injection did not execute")

    recovery = scenario.plan("resume_from_fresh_plan")
    expected = expected_actions((DAY, NEXT, LATE_ANCHOR), "SKIP")
    expected[(DAY, "1m")] = expected[(DAY, "1d")] = "REBUILD"
    require(row_actions(recovery) == expected, "recovery regenerated wrong partitions")
    scenario.execute(recovery, published=2, skipped=7)
    scenario.stages[-1]["cross_frequency"] = cross_frequency(
        root, (DAY, NEXT, LATE_ANCHOR), batch_size)

    final = scenario.plan("final_full_verification")
    require(row_actions(final) == expected_actions((DAY, NEXT, LATE_ANCHOR), "SKIP"),
            "final corpus not up to date")
    inv = dr.inventory(data_root=root)
    coverage = [r for r in inv.coverage.to_pylist()
                if r["dataset"] == "ohlcv" and r["product"] == "ES"]
    require(len(coverage) == 3 and all(r["partitions"] == 3
            and r["valid_footers"] == 3 and r["empty_partitions"] == 2
            for r in coverage), "final inventory coverage")
    rss = builder._peak_rss_bytes()
    require(rss is not None and rss < RSS_TARGET, "process RSS budget exceeded or unavailable")
    return dict(status="PASS", synthetic_only=True, seed=seed, batch_size=batch_size,
                initial_rows=rows, late_rows=late_rows, fixture_seconds=fixture_seconds,
                elapsed_seconds=time.perf_counter()-started, peak_rss_bytes=rss,
                peak_rss_target_bytes=RSS_TARGET, stages=scenario.stages,
                final_coverage=coverage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000,
                        help="Initial prints across two synthetic tapes")
    parser.add_argument("--batch-size", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=20261203)
    args = parser.parse_args()
    if not 100 <= args.rows <= 1_000_000 or not 1 <= args.batch_size <= 1_000_000 or args.seed < 0:
        parser.error("Require 100..1000000 rows, 1..1000000 batch size, nonnegative seed")
    # Require at least one eligible print per primary tape. A batch size of
    # one would turn every generated print into a snapshot in this fixture.
    if args.batch_size < 2:
        parser.error("Qualification fixture requires batch size >= 2")
    with tempfile.TemporaryDirectory(prefix="destiny-ohlcv-pipeline-") as directory:
        evidence = qualify(Path(directory), args.rows, args.batch_size, args.seed)
    print(json.dumps(evidence, indent=2, sort_keys=True, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
