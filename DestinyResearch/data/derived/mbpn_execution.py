"""RD.2.B.3 sequential execution of explicitly approved MBP-N plans."""
from __future__ import annotations

from collections import Counter
import json
import sys
import time
from uuid import uuid4

import pyarrow as pa

from DestinyResearch.data.common.lineage import SourceStat
from DestinyResearch.data.derived import build_mbpn as builder
from DestinyResearch.data.derived.build_trades import BuildPreconditions, BuildPreconditionError
from DestinyResearch.data.derived.mbpn_core import SCHEMA_VERSION, CONTRACT_VERSION
from DestinyResearch.data.derived.mbpn_freshness import MBPNInspection
from DestinyResearch.data.derived.mbpn_planning import (
    MBPNPlan, _PLAN_SCHEMA, _digest, _discover, _depths, planned_mbpn_action,
)
from DestinyResearch.data.derived.reporting import AuditJournal, GenerationReport, utc_now
from DestinyResearch.data.paths import mbpn_partition_path, partition_path, parse_date, product_from_contract

_REPORT_SCHEMA = pa.schema([
    ("product", pa.string()), ("contract", pa.string()), ("partition_date", pa.string()),
    ("depth", pa.uint8()), ("source_path", pa.string()), ("destination_path", pa.string()),
    ("planned_action", pa.string()), ("freshness", pa.string()),
    ("outcome", pa.string()), ("reason_code", pa.string()), ("detail", pa.string()),
    ("started_at_utc", pa.string()), ("ended_at_utc", pa.string()),
    ("source_sha256", pa.string()), ("source_rows", pa.uint64()), ("snapshots", pa.uint64()),
    ("source_size_bytes", pa.uint64()), ("output_size_bytes", pa.uint64()),
    ("build_elapsed_seconds", pa.float64()), ("peak_rss_bytes", pa.uint64()),
    ("quality_counters_json", pa.string()),
])


def _prepare(plan, confirm):
    if not isinstance(plan, MBPNPlan):
        raise TypeError("Expected an MBPNPlan")
    if confirm != plan.plan_id or plan.plan_id != _digest(plan):
        raise ValueError("Confirmation must match the unmodified plan ID")
    if not plan.executable or not plan.partitions.schema.equals(_PLAN_SCHEMA, check_metadata=True):
        raise ValueError("Plan is not executable or schema is invalid")
    if (_depths(plan.depths) != plan.depths or plan.mode not in ("missing", "stale", "force")
            or plan.verification not in ("quick", "full") or type(plan.batch_size) is not int
            or plan.batch_size <= 0):
        raise ValueError("Invalid plan settings")
    root = plan.data_root.resolve(strict=True)
    if root != plan.data_root or not root.is_dir():
        raise BuildPreconditionError("Approved data root changed")
    keys, _, complete = _discover(root, plan.scope, plan.depths)
    prepared, seen = [], set()
    for row in plan.partitions.to_pylist():
        contract, day, depth = row["contract"], parse_date(row["partition_date"]), row["depth"]
        key = (contract, day, depth)
        if key in seen or key not in keys or depth not in plan.depths:
            raise BuildPreconditionError(f"Duplicate or changed scope: {key}")
        seen.add(key)
        source = partition_path("mbo", contract, day, root)
        dest = mbpn_partition_path(contract, day, depth, root)
        if (row["source_path"] != source.relative_to(root).as_posix()
                or row["destination_path"] != dest.relative_to(root).as_posix()
                or row["product"] != product_from_contract(contract)):
            raise ValueError("Noncanonical plan identity")
        if row["source_stat"] is None or row["blocked"]:
            raise ValueError("Unresolved source")
        src_stat = SourceStat(**row["source_stat"])
        dst_stat = SourceStat(**row["destination_stat"]) if row["destination_stat"] else None
        if (dst_stat is None) != (row["freshness"] == "MISSING"):
            raise ValueError("Destination snapshot contradicts freshness")
        inspection = MBPNInspection(source, dest, depth, source_stat=src_stat,
                                    destination_stat=dst_stat, source_status=row["source_status"],
                                    destination_status=row["destination_status"],
                                    freshness=row["freshness"])
        if (row["action"] != planned_mbpn_action(plan.mode, inspection)
                or row["action"] not in ("BUILD", "REBUILD", "SKIP", "REPORT")):
            raise ValueError("Invalid approved action")
        expected = BuildPreconditions(src_stat, dst_stat, row["verified_sha256"])
        prepared.append((row, day, source, dest, expected))
    if not complete or seen != keys:
        raise BuildPreconditionError("Scope discovery changed; create a new plan")
    for _, _, source, dest, expected in prepared:
        expected.check(root, source, dest)
    return prepared


def execute_mbpn_plan(plan: MBPNPlan, *, confirm_plan_id: str,
                      progress: bool = True) -> GenerationReport:
    """Stop on any failure. A new approved plan is required for resumption.

    Initial audit files precede any publication. A per-key START/OUTCOME
    journal records partial progress, not an all-plan transaction. An
    interrupted in-flight build is conservatively UNKNOWN until reconciled.
    """
    if type(progress) is not bool:
        raise TypeError("progress must be bool")
    prepared = _prepare(plan, confirm_plan_id)
    generator = builder._identity()
    run_id, started_at = uuid4().hex, utc_now()
    started = time.perf_counter()
    journal = AuditJournal(plan, run_id, generator, started_at=started_at,
                           on_error="stop", compression="zstd", dataset="mbpn",
                           schema_version=SCHEMA_VERSION, contract_version=CONTRACT_VERSION,
                           extra_metadata={"depths": list(plan.depths)})
    records = [{**{k: row[k] for k in ("product", "contract", "partition_date", "depth",
                                       "source_path", "destination_path", "freshness")},
                "planned_action": row["action"], "outcome": "NOT_RUN",
                "reason_code": "NOT_ATTEMPTED", "detail": ""}
               for row, *_ in prepared]
    status, stop_reason, audit_errors, active = "COMPLETED", None, [], None

    def append(record):
        journal.append(record)

    try:
        for i, (row, day, source, dest, expected) in enumerate(prepared):
            record = records[i]
            active = i
            record["started_at_utc"] = utc_now()
            append(dict(event="START", **record))
            try:
                expected.check(plan.data_root, source, dest)
                if builder._identity() != generator:
                    raise BuildPreconditionError("Generator context changed")
                if row["action"] == "SKIP":
                    record.update(outcome="SKIPPED", reason_code=row["reason_code"])
                elif row["action"] == "REPORT":
                    record.update(outcome="REPORTED", reason_code=row["reason_code"],
                                  detail=row["detail"])
                else:
                    result = builder.build_mbpn_partition(
                        row["contract"], day, row["depth"], data_root=plan.data_root,
                        overwrite=row["action"] == "REBUILD", read_batch_size=plan.batch_size,
                        write_batch_size=plan.batch_size, _expected=expected, _generator=generator)
                    record.update(outcome="PUBLISHED", reason_code="VALIDATED_AND_PUBLISHED")
                    record.update(source_sha256=result.source_sha256,
                                  source_rows=result.source_rows, snapshots=result.snapshots,
                                  source_size_bytes=result.source_size_bytes,
                                  output_size_bytes=result.output_size_bytes,
                                  build_elapsed_seconds=result.elapsed_seconds,
                                  peak_rss_bytes=result.peak_rss_bytes,
                                  quality_counters_json=json.dumps(result.quality_counters,
                                                                  sort_keys=True))
            except Exception as exc:
                # The builder returns only after publication. If report metrics
                # fail after a returned result, do not relabel a known publish.
                if record["outcome"] != "PUBLISHED":
                    record["outcome"] = "FAILED"
                record.update(reason_code="EXECUTION_FAILED", detail=f"{type(exc).__name__}: {exc}")
                status, stop_reason = "STOPPED", record["reason_code"]
            record["ended_at_utc"] = utc_now()
            append(dict(event="OUTCOME", **record))
            active = None
            if progress:
                try:
                    print(f"[mbpn] {i+1}/{len(records)} depth={row['depth']} "
                          f"{row['contract']} {record['outcome']}", file=sys.stderr, flush=True)
                except Exception:
                    pass
            if status == "STOPPED":
                break
        if status == "COMPLETED" and any(r["outcome"] == "REPORTED" for r in records):
            status = "COMPLETED_WITH_ISSUES"
    except KeyboardInterrupt:
        status, stop_reason = "INTERRUPTED", "KEYBOARD_INTERRUPT"
        if active is not None:
            record = records[active]
            if record["outcome"] == "NOT_RUN":
                record.update(outcome="UNKNOWN", reason_code="INTERRUPTED_IN_FLIGHT",
                              detail="Reconcile destination and lineage before resuming")
            record["ended_at_utc"] = utc_now()
            try:
                append(dict(event="OUTCOME", **record))
            except Exception as exc:
                audit_errors.append(str(exc))
    except Exception as exc:
        status, stop_reason = "STOPPED", "AUDIT_WRITE_ERROR"
        audit_errors.append(str(exc))
        if active is not None and records[active]["outcome"] == "NOT_RUN":
            # A failed START means no builder invocation; leave NOT_RUN.
            records[active]["detail"] = "Audit START failed"
    finally:
        try:
            journal.close()
        except (Exception, KeyboardInterrupt) as exc:
            audit_errors.append(f"Journal close: {exc}")

    elapsed = time.perf_counter() - started
    table = pa.Table.from_pylist(records, schema=_REPORT_SCHEMA)
    counts = Counter(r["outcome"] for r in records)
    published = [r for r in records if r["outcome"] == "PUBLISHED"]
    measured = [r for r in published if all(r.get(k) is not None for k in (
        "source_rows", "snapshots", "source_size_bytes", "output_size_bytes",
        "build_elapsed_seconds", "quality_counters_json"))]
    summary = {k.lower(): counts[k] for k in
               ("PUBLISHED", "SKIPPED", "REPORTED", "FAILED", "UNKNOWN", "NOT_RUN")}
    summary.update(run_id=run_id, plan_id=plan.plan_id, planned=len(records),
                   run_status=status, stop_reason=stop_reason, started_at_utc=started_at,
                   ended_at_utc=utc_now(), elapsed_seconds=elapsed,
                   metrics_complete=len(measured) == len(published),
                   published_with_metrics=len(measured), depths=list(plan.depths))
    for k in ("source_rows", "snapshots", "source_size_bytes", "output_size_bytes",
              "build_elapsed_seconds"):
        summary[k] = sum(r[k] for r in measured)
    summary["peak_rss_bytes"] = builder._peak_rss_bytes()
    summary["source_events_per_second"] = (
        summary["source_rows"] / elapsed if elapsed > 0 and summary["metrics_complete"] else None)
    summary["bytes_per_snapshot"] = (
        summary["output_size_bytes"] / summary["snapshots"] if summary["snapshots"] else None)
    summary["snapshots_per_second"] = (
        summary["snapshots"] / elapsed if elapsed > 0 and summary["metrics_complete"] else None)
    # Per-depth metrics sum successful replay work only. RSS is a process
    # high-water mark, not an isolated partition allocation measurement.
    summary["by_depth"] = {}
    for depth in plan.depths:
        group = [r for r in records if r["depth"] == depth]
        good = [r for r in measured if r["depth"] == depth]
        outcomes = Counter(r["outcome"] for r in group)
        item = {k.lower(): outcomes[k] for k in (
            "PUBLISHED", "SKIPPED", "REPORTED", "FAILED", "UNKNOWN", "NOT_RUN")}
        item["planned"] = len(group)
        item["published_with_metrics"] = len(good)
        item["metrics_complete"] = len(good) == outcomes["PUBLISHED"]
        for k in ("source_rows", "snapshots", "source_size_bytes", "output_size_bytes",
                  "build_elapsed_seconds"):
            item[k] = sum(r[k] for r in good)
        quality = Counter()
        for row in good:
            quality.update(json.loads(row["quality_counters_json"]))
        item["quality_counters"] = dict(quality)
        item["peak_rss_bytes"] = max((r["peak_rss_bytes"] for r in good
                                      if r["peak_rss_bytes"] is not None), default=None)
        seconds = item["build_elapsed_seconds"]
        for count, rate in (("source_rows", "source_events_per_build_second"),
                            ("snapshots", "snapshots_per_build_second")):
            item[rate] = item[count] / seconds if seconds > 0 and item["metrics_complete"] else None
        item["bytes_per_snapshot"] = (item["output_size_bytes"] / item["snapshots"]
                                      if item["snapshots"] and item["metrics_complete"] else None)
        summary["by_depth"][str(depth)] = item
    # Source counts repeat when the same MBO is replayed for multiple depths.
    summary["source_counts_basis"] = "per_published_depth_replay"
    try:
        journal.write_partitions(table)
    except (Exception, KeyboardInterrupt) as exc:
        audit_errors.append(f"Partitions audit: {exc}")
    summary.update(status="AUDIT_FAILED" if audit_errors else status,
                   audit_errors=list(audit_errors))
    try:
        journal.write_summary(summary)
    except (Exception, KeyboardInterrupt) as exc:
        audit_errors.append(f"Summary audit: {exc}")
        summary.update(status="AUDIT_FAILED", audit_errors=list(audit_errors))
    return GenerationReport(run_id, plan.plan_id, journal.directory, summary["status"],
                            summary, table, tuple(audit_errors))
