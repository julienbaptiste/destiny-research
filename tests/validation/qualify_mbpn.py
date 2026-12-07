"""RD.2.C: bounded real-data MBP-N qualification, with explicit generation approval.

Default is read-only. --generate permits only BUILD and verified SKIP, never
REBUILD. No historical discovery/backfill, no source or legacy modification.
Reports go to stdout; progress and approval prompt go to stderr.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import sys
import time

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "tests/regression/shared"))

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import DestinyResearch as dr
from config import DATA_ROOT
from DestinyResearch.data.common.atomic import check_partition_path
from DestinyResearch.data.common.lineage import (
    fingerprint_source, assert_source_unchanged, assert_source_path_unchanged,
    resolve_git_identity, SourceStat,
)
from DestinyResearch.data.derived.build_trades import _peak_rss_bytes
from DestinyResearch.data.derived.mbpn_core import mbpn_schema, GENERATOR_VERSION
from DestinyResearch.data.derived.mbpn_freshness import read_mbpn_footer, COMPATIBLE_VERSIONS
from DestinyResearch.data.paths import partition_path, parse_date
from ingestion.schema import Flags, FIXED_PRICE_SCALE, UNDEF_PRICE
from reconstruction.build_mbp1 import MBP1_SCHEMA
from diagnose_mbpn_inputs import CANARIES as AUDITED
from fingerprint import semantic_parquet_fingerprint

DEPTHS = (1, 5, 10)
SPREADS = (
    ("NKD_CAL_Z25Z25", "2025-09-30"),
    ("NKD_CAL_H25M25", "2025-03-13"),
    ("ES_CAL_Z25H26", "2025-10-10"),
)
PILOT = (("FSMIM25", "2025-05-29"), SPREADS[1], ("NIYU25", "2025-06-16"))
CANARIES = (*PILOT, *(key for key in (*AUDITED, *SPREADS) if key not in PILOT))
GOLDENS = REPO / "tests/regression/corrected/r0_1_r0_2"
RSS_TARGET = 2 * 1024**3
LAST, SNAP, TOB, MBP = (int(Flags.F_LAST), int(Flags.F_SNAPSHOT),
                        int(Flags.F_TOB), int(Flags.F_MBP))


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def progress(message):
    print(f"[mbpn-qualify] {message}", file=sys.stderr, flush=True)


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def _stat(root, path):
    check_partition_path(root, path, allow_missing=False)
    return SourceStat.from_stat(path.lstat())


def _file_record(fp):
    return dict(path=fp.relative_path, sha256=fp.sha256, bytes=fp.stat.size_bytes)


def _fingerprint(root, path):
    check_partition_path(root, path, allow_missing=False)
    with path.open("rb") as handle:
        fp = fingerprint_source(path, handle, data_root=root)
        assert_source_unchanged(path, handle, fp)
    assert_source_path_unchanged(path, fp)
    return fp


def golden_index():
    manifest = json.loads((GOLDENS / "manifest.json").read_text())
    index = {}
    for entries in manifest["entries"].values():
        for kind, entry in entries.items():
            golden = json.loads((REPO / entry["golden"]).read_text())
            fp = golden["full_fingerprint"]
            require(kind == golden["kind"] and fp["semantic_sha256"] == entry["semantic_sha256"],
                    "Corrected golden manifest mismatch")
            key = (golden["contract"], golden["date"], kind)
            require(key not in index, f"Duplicate corrected golden: {key}")
            index[key] = fp
    require(len(index) == 12, "Expected twelve corrected golden references")
    return index


def check_golden(path, fp, expected):
    """A physical match is sufficient; otherwise require exact semantic match."""
    if expected is None:
        return None
    if fp.sha256 == expected["file_sha256"]:
        return dict(status="PASS", method="PHYSICAL_SHA256",
                    semantic_sha256=expected["semantic_sha256"])
    actual = semantic_parquet_fingerprint(
        path, columns=expected["columns"], batch_size=expected["batch_size"])
    fields = ("semantic_sha256", "row_count", "rows_hashed", "columns", "batch_size", "schema")
    require(actual["file_sha256"] == fp.sha256, f"Golden source changed: {path}")
    require(all(actual[k] == expected[k] for k in fields),
            f"Corrected golden semantic mismatch: {path}")
    return dict(status="PASS", method="SEMANTIC_SHA256",
                semantic_sha256=actual["semantic_sha256"])


def _selected_ordinals(count, width):
    """Five deterministic contiguous windows, spread across the emitted stream."""
    if not count:
        return set()
    length = min(width, count)
    return {i for quarter in range(5)
            for i in range((count-length)*quarter//4, (count-length)*quarter//4+length)}


def _sample(batch, offset, ordinals, samples, books):
    """Retain only bounded windows plus the first snapshot of every book."""
    wanted = {i-offset for i in ordinals if offset <= i < offset+batch.num_rows}
    iid, pid = batch.column("instrument_id"), batch.column("publisher_id")
    for instrument in pc.unique(iid).to_pylist():
        for publisher in pc.unique(pid).to_pylist():
            key = (instrument, publisher)
            if key in books:
                continue
            hits = pc.indices_nonzero(pc.and_(pc.equal(iid, instrument), pc.equal(pid, publisher)))
            if len(hits):
                wanted.add(hits[0].as_py())
                books.add(key)
    if wanted:
        positions = sorted(wanted)
        for i, row in zip(positions, batch.take(pa.array(positions, type=pa.int64())).to_pylist()):
            samples[offset+i] = row


def _equal(left, right, names, offset, label):
    a, b = left.select(names), right.select(names)
    if a.equals(b, check_metadata=False):
        return
    for name in names:
        if not a.column(name).equals(b.column(name)):
            for i, (x, y) in enumerate(zip(a.column(name), b.column(name))):
                if not x.equals(y):
                    raise ValueError(f"{label}: mismatch at output row {offset+i}, field {name}")
            raise ValueError(f"{label}: mismatch at output row {offset}, field {name}")
    raise ValueError(f"{label}: schema mismatch at output row {offset}")


def compare_projections(readers, batch_size, sample_width):
    """Align four streams without depending on their physical row-group layout."""
    expected = {"legacy": MBP1_SCHEMA, **{n: mbpn_schema(n) for n in DEPTHS}}
    count = readers["legacy"].metadata.num_rows
    for key, reader in readers.items():
        require(reader.schema_arrow.equals(expected[key], check_metadata=False),
                f"Unexpected schema for {key}")
        require(reader.metadata.num_rows == count, f"Snapshot count differs for {key}")
    streams = {key: iter(reader.iter_batches(batch_size=batch_size, use_threads=False))
               for key, reader in readers.items()}

    def advance(key):
        return next((batch for batch in streams[key] if batch.num_rows), None)

    batches = {key: advance(key) for key in streams}
    positions = dict.fromkeys(streams, 0)
    offset = 0
    ordinals = _selected_ordinals(count, sample_width)
    samples, books = {}, set()
    while all(batch is not None for batch in batches.values()):
        size = min(batch.num_rows-positions[key] for key, batch in batches.items())
        aligned = {key: batch.slice(positions[key], size) for key, batch in batches.items()}
        for n in DEPTHS:
            _equal(aligned["legacy"], aligned[n], MBP1_SCHEMA.names, offset, f"legacy -> {n}")
        _equal(aligned[10], aligned[5], expected[5].names, offset, "10 -> 5")
        _equal(aligned[5], aligned[1], expected[1].names, offset, "5 -> 1")
        _sample(aligned[10], offset, ordinals, samples, books)
        offset += size
        for key in streams:
            positions[key] += size
            if positions[key] == batches[key].num_rows:
                batches[key], positions[key] = advance(key), 0
    require(offset == count and all(batch is None for batch in batches.values()),
            "Unequal projection stream exhaustion")
    require(ordinals <= samples.keys(), "Missing deterministic oracle samples")
    return count, samples


def independent_oracle(source, samples, snapshot_count, batch_size):
    """Replay the entire observed prefix from row zero with plain dictionaries.

    No production Market, Book, SortedDict, transitions or top-N extraction.
    Aggregate quantities/counts from scratch only at selected terminal groups.
    This checks ordinary MBO (the audited scope); TOB/MBP fails explicitly.
    A reset anchors observed state, not proof of complete vendor acquisition.
    """
    names = ("ts_event", "ts_recv", "action", "side", "price", "size", "order_id",
             "flags", "norm_flags", "sequence", "subsequence", "instrument_id", "publisher_id")
    books = defaultdict(dict)
    reset = {}
    orphans = Counter()
    checked = Counter()
    sampled_books = Counter()
    seeded = Counter()
    rank10 = Counter()
    group_key, group_snapshot = None, False
    group_flags = group_norm = 0
    eligible = False
    emitted = index = 0
    for batch in source.iter_batches(batch_size=batch_size, columns=list(names), use_threads=False):
        for (event, recv, action, side, price, size, oid, flags, norm, seq, subseq, iid, pid) in zip(
                *(batch.column(name).to_pylist() for name in names)):
            key = (iid, pid)
            snapshot = bool(flags & SNAP)
            require(not flags & (TOB|MBP), f"Oracle ordinary-MBO scope exceeded at source row {index}")
            if group_key is None:
                group_key, group_snapshot = key, snapshot
            require(group_key == key and group_snapshot == snapshot, f"Mixed group at {index}")
            group_flags |= flags
            group_norm |= norm
            book = books[key]
            order = (side, oid)
            if action == "CLEAR":
                book.clear()
                reset[key] = index
                orphans[key] = 0
            elif action in ("ADD", "MODIFY"):
                require(side in ("BID", "ASK") and oid and size > 0 and price != UNDEF_PRICE,
                        f"Invalid resting event at {index}")
                if action == "ADD":
                    require(order not in book, f"Duplicate ADD at {index}")
                elif order not in book:
                    orphans[key] += 1
                book[order] = (price, size)
            elif action == "CANCEL":
                if order not in book:
                    orphans[key] += 1
                else:
                    p, q = book[order]
                    require(price in (0, p) and 0 < size <= q, f"Invalid CANCEL at {index}")
                    if size == q:
                        del book[order]
                    else:
                        book[order] = (p, q-size)
            else:
                require(action in ("TRADE", "FILL", "NONE"), f"Unknown action at {index}")
            eligible |= not snapshot and action != "NONE"
            if flags & LAST:
                if not snapshot and eligible:
                    if emitted in samples:
                        actual = samples[emitted]
                        expected = dict(ts_event=event, ts_recv=recv, action=action, side=side,
                                        price=price/float(FIXED_PRICE_SCALE), flags=flags,
                                        sequence=seq, subsequence=subseq, source_row_index=index,
                                        instrument_id=iid, publisher_id=pid, norm_flags=norm,
                                        group_flags=group_flags, group_norm_flags=group_norm,
                                        bid_depth_limited=False, ask_depth_limited=False)
                        for book_side, label in (("BID", "bid"), ("ASK", "ask")):
                            sizes, counts = Counter(), Counter()
                            for (s, _), (p, q) in book.items():
                                if s == book_side:
                                    sizes[p] += q
                                    counts[p] += 1
                            prices = sorted(sizes, reverse=book_side == "BID")[:10]
                            if len(prices) == 10:
                                rank10[label] += 1
                            for rank in range(10):
                                p = prices[rank] if rank < len(prices) else None
                                expected[f"{label}_px_{rank:02d}"] = (
                                    None if p is None else p/float(FIXED_PRICE_SCALE))
                                expected[f"{label}_sz_{rank:02d}"] = None if p is None else sizes[p]
                                expected[f"{label}_ct_{rank:02d}"] = None if p is None else counts[p]
                        require(actual.keys() == expected.keys(),
                                f"Oracle schema mismatch at source row {index}")
                        for name, value in expected.items():
                            require(actual[name] == value,
                                    f"Oracle mismatch at source row {index}, field {name}")
                        checked["snapshots"] += 1
                        book_label = f"{iid}/{pid}"
                        sampled_books[book_label] += 1
                        if key in reset:
                            seeded["after_observed_clear"] += 1
                        else:
                            seeded["from_partition_start_without_clear"] += 1
                        if orphans[key]:
                            seeded["with_prior_orphan_since_reset"] += 1
                    emitted += 1
                group_key, group_flags, group_norm, eligible = None, 0, 0, False
            index += 1
    require(group_key is None and index == source.metadata.num_rows, "Incomplete oracle source replay")
    require(emitted == snapshot_count and checked["snapshots"] == len(samples),
            "Oracle population/sample mismatch")
    return dict(source_rows=index, emitted=emitted, checked=checked["snapshots"],
                sampled_books=dict(sampled_books), seed_evidence=dict(seeded),
                occupied_rank_10=dict(rank10), prefix_replayed=True,
                sample_source_rows=[samples[k]["source_row_index"] for k in sorted(samples)])


def qualify_partition(root, contract, day, *, batch_size, sample_width, goldens):
    started = time.perf_counter()
    source_path = partition_path("mbo", contract, day, root)
    legacy_path = partition_path("mbp1", contract, day, root)
    paths = {"source": source_path, "legacy": legacy_path,
             **{n: dr.mbpn_partition_path(contract, day, n, root) for n in DEPTHS}}
    fps, handles, readers = {}, {}, {}
    with ExitStack() as stack:
        for key, path in paths.items():
            check_partition_path(root, path, allow_missing=False)
            handle = stack.enter_context(path.open("rb"))
            handles[key] = handle
            fps[key] = fingerprint_source(path, handle, data_root=root)
            readers[key] = stack.enter_context(pq.ParquetFile(handle, page_checksum_verification=True))
        quality, output = {}, {}
        for n in DEPTHS:
            meta, versions, count, counters = read_mbpn_footer(
                readers[n].metadata, source_relative=fps["source"].relative_path, depth=n)
            require(versions in COMPATIBLE_VERSIONS and
                    meta["destiny.source.sha256"] == fps["source"].sha256 and
                    int(meta["destiny.source.row_count"]) == readers["source"].metadata.num_rows and
                    int(meta["destiny.source.size_bytes"]) == fps["source"].stat.size_bytes,
                    f"Source revision mismatch for depth {n}")
            quality[n] = counters
            output[str(n)] = dict(**_file_record(fps[n]), snapshots=count,
                                  bytes_per_snapshot=fps[n].stat.size_bytes/count if count else None,
                                  generator_commit=meta["destiny.generator.git_commit"])
        require(quality[1] == quality[5] == quality[10], "Cross-depth quality counter mismatch")
        t0 = time.perf_counter()
        count, samples = compare_projections({k: readers[k] for k in ("legacy", *DEPTHS)},
                                            batch_size, sample_width)
        parity_seconds = time.perf_counter()-t0
        t0 = time.perf_counter()
        oracle = independent_oracle(readers["source"], samples, count, batch_size)
        oracle_seconds = time.perf_counter()-t0
        golden_results = {}
        for key, kind in (("source", "mbo"), ("legacy", "mbp1")):
            result = check_golden(paths[key], fps[key], goldens.get((contract, day, kind)))
            if result is not None:
                golden_results[kind] = result
        for key in paths:
            assert_source_unchanged(paths[key], handles[key], fps[key])
    for key, path in paths.items():
        assert_source_path_unchanged(path, fps[key])
    return dict(contract=contract, physical_date=day, status="PASS",
                source=_file_record(fps["source"]), legacy=_file_record(fps["legacy"]),
                source_rows=oracle["source_rows"], snapshots=count, outputs=output,
                quality_counters=quality[10], parity=dict(legacy_l1=3, cross_depth=2,
                                                           exact_rows=count),
                oracle=oracle, goldens=golden_results,
                parity_seconds=parity_seconds, oracle_seconds=oracle_seconds,
                elapsed_seconds=time.perf_counter()-started), fps


def _approve(token):
    progress(f"Type campaign ID {token} to execute only the displayed plans:")
    return sys.stdin.readline().strip()


def qualify(root, partitions, *, generate=False, batch_size=20_000, sample_width=64,
            approve=_approve, goldens=None, identity=None):
    """A failed scope is never reported as qualified; rerun requires a fresh plan."""
    started = time.perf_counter()
    report = dict(status="FAIL", scope=[list(k) for k in partitions], depths=list(DEPTHS),
                  generate=generate, plans=[], runs=[], qualification=[], freshness=[],
                  approval=None, started_at_utc=datetime.now(timezone.utc).isoformat())
    try:
        require(type(batch_size) is int and 1 <= batch_size <= 100_000, "Invalid batch size")
        require(type(sample_width) is int and 1 <= sample_width <= 256, "Invalid sample width")
        require(partitions and len(set(partitions)) == len(partitions), "Empty or duplicate scope")
        root = Path(root).resolve(strict=True)
        require(root.is_dir(), "Invalid data root")
        report["data_root"] = str(root)
        report["disk_free_before_bytes"] = shutil.disk_usage(root).free
        progress(f"Data root: {root}; free GiB={report['disk_free_before_bytes']/2**30:.2f}")
        git = identity or (lambda: resolve_git_identity(REPO, version=GENERATOR_VERSION))
        generator = git()
        report["generator"] = asdict(generator)
        goldens = golden_index() if goldens is None else goldens
        anchors = {}
        plans = []
        # Check all reference files before any build. Keep only stat metadata.
        for contract, day in partitions:
            for kind in ("mbo", "mbp1"):
                path = partition_path(kind, contract, day, root)
                anchors[path] = _stat(root, path)
        for contract, day in partitions:
            if not generate:
                continue
            progress(f"Planning {contract} {day}")
            t0 = time.perf_counter()
            plan = dr.plan_mbpn(contracts=[contract], date=day, depths=DEPTHS,
                                mode="missing", verification="full", batch_size=batch_size,
                                data_root=root)
            rows = plan.partitions.to_pylist()
            report["plans"].append(dict(contract=contract, physical_date=day,
                                        plan_id=plan.plan_id, actions=[r["action"] for r in rows],
                                        elapsed_seconds=time.perf_counter()-t0))
            require(plan.executable and len(rows) == 3 and
                    all((r["action"], r["freshness"]) in
                        (("BUILD", "MISSING"), ("SKIP", "UP_TO_DATE")) for r in rows),
                    f"Only BUILD or verified SKIP permitted: {contract} {day}")
            progress(f"  {contract} {day}: " + ", ".join(
                f"N={r['depth']} {r['action']}/{r['freshness']}" for r in rows))
            plans.append(plan)
        if generate:
            token = _digest(dict(root=str(root), plans=[p.plan_id for p in plans],
                                 generator=asdict(generator)))
            report["approval"] = dict(campaign_id=token, accepted=False)
            progress(f"{len(plans)} physical MBO keys, {sum(len(p.depths) for p in plans)} "
                     f"depth outputs, actions={dict(Counter(a for p in report['plans'] for a in p['actions']))}")
            require(approve(token) == token, "Campaign approval refused")
            report["approval"]["accepted"] = True
        for i, (contract, day) in enumerate(partitions):
            progress(f"{i+1}/{len(partitions)} {contract} {day}")
            require(git() == generator, "Git identity changed")
            for path, observed in anchors.items():
                require(_stat(root, path) == observed, f"Reference changed: {path}")
            if generate:
                plan = plans[i]
                result = dr.execute_mbpn_plan(plan, confirm_plan_id=plan.plan_id)
                report["runs"].append(dict(contract=contract, physical_date=day,
                                           status=result.status, run_id=result.run_id,
                                           report_dir=str(result.report_dir), summary=result.summary,
                                           partitions=result.partitions.to_pylist()))
                require(result.status == "COMPLETED" and not result.audit_errors,
                        f"Generation failed: {contract} {day}")
            row, fps = qualify_partition(root, contract, day, batch_size=batch_size,
                                         sample_width=sample_width, goldens=goldens)
            row["status"] = "PARITY_ORACLE_PASS"
            report["qualification"].append(row)
            # Full repeat plan: exact replay of all depths must produce SKIP.
            t0 = time.perf_counter()
            repeat = dr.plan_mbpn(contracts=[contract], date=day, depths=DEPTHS,
                                  mode="stale", verification="full", batch_size=batch_size,
                                  data_root=root)
            decisions = repeat.partitions.to_pylist()
            report["freshness"].append(dict(contract=contract, physical_date=day,
                plan_id=repeat.plan_id, actions=[r["action"] for r in decisions],
                elapsed_seconds=time.perf_counter()-t0))
            require(repeat.executable and len(decisions) == 3 and
                    all(r["action"] == "SKIP" and r["freshness"] == "UP_TO_DATE" and
                        r["verified_sha256"] == fps["source"].sha256 for r in decisions),
                    f"Full freshness failed: {contract} {day}")
            for n in DEPTHS:
                assert_source_path_unchanged(dr.mbpn_partition_path(contract, day, n, root), fps[n])
            require(git() == generator, "Git identity changed during qualification")
            row["status"] = "PASS"
            progress(f"PASS {contract} {day}: {row['snapshots']:,} snapshots; "
                     f"{row['oracle']['checked']} independent samples")
        for path, observed in anchors.items():
            require(_stat(root, path) == observed, f"Reference changed: {path}")
        require(sum(len(r["goldens"]) for r in report["qualification"]) ==
                sum((c, d, kind) in goldens for c, d in partitions for kind in ("mbo", "mbp1")),
                "Corrected golden coverage mismatch")
        report["disk_free_after_bytes"] = shutil.disk_usage(root).free
        report["status"] = "PASS"
    except KeyboardInterrupt:
        report.update(status="INTERRUPTED", error="Operator interrupted; inspect generation audits")
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
    rows = [r for r in report["qualification"] if r["status"] == "PASS"]
    report["build_metrics_by_depth"] = {}
    for depth in DEPTHS:
        built = [r for run in report["runs"] for r in run["partitions"]
                 if r["depth"] == depth and r["outcome"] == "PUBLISHED"
                 and r.get("build_elapsed_seconds") is not None]
        metrics = {k: sum(r[k] for r in built) for k in (
            "source_rows", "snapshots", "output_size_bytes", "build_elapsed_seconds")}
        seconds = metrics["build_elapsed_seconds"]
        metrics.update(published=len(built),
                       source_events_per_second=metrics["source_rows"]/seconds if seconds else None,
                       snapshots_per_second=metrics["snapshots"]/seconds if seconds else None,
                       bytes_per_snapshot=metrics["output_size_bytes"]/metrics["snapshots"]
                       if metrics["snapshots"] else None,
                       peak_rss_bytes=max((r["peak_rss_bytes"] for r in built
                                           if r["peak_rss_bytes"] is not None), default=None))
        report["build_metrics_by_depth"][str(depth)] = metrics
    report.update(qualified_partitions=len(rows), source_rows=sum(r["source_rows"] for r in rows),
                  snapshots_per_depth=sum(r["snapshots"] for r in rows),
                  oracle_samples=sum(r["oracle"]["checked"] for r in rows),
                  golden_checks=sum(len(r["goldens"]) for r in rows),
                  elapsed_seconds=time.perf_counter()-started,
                  peak_rss_bytes=_peak_rss_bytes(), rss_target_bytes=RSS_TARGET,
                  ended_at_utc=datetime.now(timezone.utc).isoformat(),
                  limitations=["Independent oracle verifies observed MBO state, not acquisition completeness.",
                               "Full freshness checks reproducibility, not independent book correctness.",
                               "RSS is process high-water; historical MBP-1 lacks source hash lineage.",
                               "No historical backfill or automatic replacement of existing outputs."])
    rss = report["peak_rss_bytes"]
    report["rss_target_met"] = None if rss is None else rss <= RSS_TARGET
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=DATA_ROOT)
    parser.add_argument("--pilot", action="store_true", help="Three small audited anchors")
    parser.add_argument("--partition", action="append", nargs=2, metavar=("CONTRACT", "DATE"))
    parser.add_argument("--generate", action="store_true", help="Require interactive plan approval")
    parser.add_argument("--batch-size", type=int, default=20_000)
    parser.add_argument("--sample-width", type=int, default=64)
    args = parser.parse_args()
    if args.pilot and args.partition:
        parser.error("Use pilot or explicit partition(s), not both")
    partitions = (tuple((c, parse_date(d).isoformat()) for c, d in args.partition)
                  if args.partition else PILOT if args.pilot else CANARIES)
    result = qualify(args.data_root, partitions, generate=args.generate,
                     batch_size=args.batch_size, sample_width=args.sample_width)
    print(json.dumps(result, indent=2, sort_keys=True, allow_nan=False))
    progress(result["status"] + (f": {result['error']}" if "error" in result else ""))
    return 0 if result["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
