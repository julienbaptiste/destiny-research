"""Sequential execution of an explicitly approved Trades Only generation plan."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import time
from typing import Literal
from uuid import uuid4

import pyarrow as pa

from DestinyResearch.data.common.lineage import SourceChangedError, SourceStat
from DestinyResearch.data.derived.build_trades import (
    BuildPreconditionError, BuildPreconditions, GeneratorContextError,
    DEFAULT_COMPRESSION, _peak_rss_bytes, _qualified_identity, build_trades_partition,
)
from DestinyResearch.data.derived.freshness import PartitionInspection
from DestinyResearch.data.derived.planning import (
    GenerationPlan, _PLAN_SCHEMA, _selected, planned_action,
)
from DestinyResearch.data.derived.reporting import (
    AuditJournal, GenerationReport, report_table, summarize, utc_now,
)
from DestinyResearch.data.paths import parse_date, partition_path, product_from_contract


class AuditWriteError(RuntimeError):
    """Audit persistence failed; this does not imply published data is invalid."""


def _validate_plan(plan: GenerationPlan, confirm_plan_id: str):
    """Validate the in-memory plan shape and frozen canonical scope."""
    if not isinstance(plan, GenerationPlan):
        raise TypeError("Expected a GenerationPlan from plan_trades()")
    if not isinstance(confirm_plan_id, str) or confirm_plan_id != plan.plan_id:
        raise ValueError("Explicit confirmation must match plan.plan_id")
    if not plan.partitions.schema.equals(_PLAN_SCHEMA, check_metadata=True):
        raise ValueError("Unexpected generation plan schema")
    if not plan.executable:
        raise ValueError("Generation plan is not executable; resolve issues or replan")
    if (plan.mode not in ("missing", "stale", "force")
            or plan.verification not in ("quick", "full")
            or type(plan.batch_size) is not int or plan.batch_size <= 0):
        raise ValueError("Invalid generation plan settings")
    root = plan.data_root.resolve(strict=True)
    if root != plan.data_root or not root.is_dir():
        raise BuildPreconditionError("Approved data root is no longer canonical")
    seen = set()
    prepared = []
    for row in plan.partitions.to_pylist():
        contract, day = row["contract"], parse_date(row["partition_date"])
        key = (contract, day)
        if key in seen or not _selected(plan.scope, contract, day):
            raise ValueError(f"Duplicate or out-of-scope plan key: {key}")
        seen.add(key)
        source = partition_path("mbo", contract, day, root)
        dest = partition_path("trades", contract, day, root)
        if (row["source_path"] != source.relative_to(root).as_posix()
                or row["destination_path"] != dest.relative_to(root).as_posix()
                or row["product"] != product_from_contract(contract)):
            raise ValueError(f"Noncanonical plan paths or identity: {key}")
        if row["source_stat"] is None or row["freshness"] not in (
            "MISSING", "UNVERIFIED", "UP_TO_DATE", "STALE", "INVALID"
        ):
            raise ValueError(f"Unresolved source or freshness: {key}")
        source_stat = SourceStat(**row["source_stat"])
        dest_stat = SourceStat(**row["destination_stat"]) if row["destination_stat"] else None
        if (dest_stat is None) != (row["freshness"] == "MISSING"):
            raise ValueError(f"Destination snapshot contradicts freshness: {key}")
        inspection = PartitionInspection(
            source, dest, source_stat=source_stat, destination_stat=dest_stat,
            source_status=row["source_status"], destination_status=row["destination_status"],
            freshness=row["freshness"],
        )
        if row["action"] != planned_action(plan.mode, inspection) or row["action"] not in (
            "BUILD", "REBUILD", "SKIP", "REPORT"
        ):
            raise ValueError(f"Invalid approved action: {key}")
        expected = BuildPreconditions(source_stat, dest_stat, row["verified_sha256"])
        prepared.append((row, day, source, dest, expected))
    # All selected keys (including skipped/reported ones) are checked before
    # audit creation or any publication. New out-of-plan keys are not added.
    for row, day, source, dest, expected in prepared:
        expected.check(root, source, dest)
    return prepared


def _initial_outcome(row: dict) -> dict:
    return {**{k: row[k] for k in (
        "product", "contract", "partition_date", "source_path", "destination_path", "freshness",
    )}, "planned_action": row["action"], "outcome": "NOT_RUN",
        "reason_code": "NOT_ATTEMPTED", "detail": ""}


def _published(result) -> dict:
    return dict(
        outcome="PUBLISHED", reason_code="VALIDATED_AND_PUBLISHED", detail="",
        source_sha256=result.source_sha256, source_row_count=result.source_row_count,
        trade_count=result.trade_count, trade_volume=result.trade_volume,
        source_size_bytes=result.source_size_bytes, output_size_bytes=result.output_size_bytes,
        quality_counters_json=json.dumps(dict(result.quality_counters), sort_keys=True),
        fingerprint_seconds=result.fingerprint_seconds,
        extraction_write_seconds=result.extraction_write_seconds,
        validation_seconds=result.validation_seconds,
        build_elapsed_seconds=result.elapsed_seconds, peak_rss_bytes=result.peak_rss_bytes,
    )


def _event(journal: AuditJournal, record: dict) -> None:
    try:
        journal.append(record)
    except Exception as exc:
        raise AuditWriteError(f"Cannot append run journal: {exc}") from exc


def _failure(exc: Exception) -> tuple[str, bool]:
    """Conservative taxonomy: unknown, I/O and context errors stop the run."""
    if isinstance(exc, (BuildPreconditionError, SourceChangedError, FileExistsError)):
        return "PRECONDITION_CHANGED", True
    if isinstance(exc, GeneratorContextError):
        return "GENERATOR_CONTEXT_CHANGED", True
    # ArrowInvalid/ValueError cover known input/validation defects. ArrowIOError
    # and other I/O exceptions are systemic even if only one file is affected.
    if isinstance(exc, OSError):
        return "IO_ERROR", True
    if isinstance(exc, (ValueError, pa.ArrowInvalid, OverflowError)):
        return "PARTITION_VALIDATION_FAILED", False
    return "UNEXPECTED_ERROR", True


def execute_trades_plan(
    plan: GenerationPlan, *, confirm_plan_id: str,
    progress: bool = True, on_error: Literal["stop", "continue"] = "stop",
    compression: str = DEFAULT_COMPRESSION,
) -> GenerationReport:
    """Execute only the approved frozen plan, one partition at a time.

    Reject invalid/stale plans before any writes. A run starts only after
    initial audit artifacts are created. Local validation failures may be
    continued explicitly; changed preconditions, Git, I/O or audit failures
    always stop. KeyboardInterrupt returns an interrupted report where
    possible; an in-flight build has UNKNOWN outcome until reconciled.
    Resume with a new plan, not by replaying the old plan or journal.
    Requires a fresh Python process, clean checkout and stopped data writers.
    """
    if type(progress) is not bool:
        raise TypeError("progress must be bool")
    if on_error not in ("stop", "continue"):
        raise ValueError("on_error must be stop or continue")
    if not isinstance(compression, str) or not compression.strip():
        raise ValueError("compression must be a nonempty codec")
    codec = compression.lower()
    if codec in ("none", "uncompressed"):
        compression = "NONE"
    else:
        if codec not in ("snappy", "gzip", "brotli", "zstd", "lz4") or not pa.Codec.is_available(codec):
            raise ValueError(f"Unavailable compression codec: {compression}")
        compression = codec
    started = time.perf_counter()
    started_at = utc_now()
    prepared = _validate_plan(plan, confirm_plan_id)
    generator = _qualified_identity()
    run_id = uuid4().hex
    try:
        journal = AuditJournal(plan, run_id, generator, started_at=started_at,
                               on_error=on_error, compression=compression)
    except Exception as exc:
        raise AuditWriteError(
            f"Cannot initialize audit for run {run_id}; no generation attempted: {exc}"
        ) from exc

    rows = [_initial_outcome(item[0]) for item in prepared]
    status = "COMPLETED"
    stop_reason = None
    audit_errors: list[str] = []
    active = None
    published_count = 0
    published_source_rows = 0
    published_trade_count = 0
    failed_count = 0
    last_progress = started

    try:
        for i, (row, day, source, dest, expected) in enumerate(prepared):
            record = rows[i]
            _event(journal, dict(event="START", at_utc=utc_now(), contract=row["contract"],
                                 partition_date=row["partition_date"], action=row["action"]))
            active = i
            record["started_at_utc"] = utc_now()
            try:
                expected.check(plan.data_root, source, dest)
                if row["action"] in ("BUILD", "REBUILD"):
                    result = build_trades_partition(
                        row["contract"], day, data_root=plan.data_root,
                        batch_size=plan.batch_size, compression=compression,
                        overwrite=row["action"] == "REBUILD",
                        _expected=expected, _generator=generator,
                    )
                    # Mark publication immediately after the builder returns.
                    record.update(outcome="PUBLISHED", reason_code="VALIDATED_AND_PUBLISHED")
                    record.update(_published(result))
                    published_count += 1
                    published_source_rows += result.source_row_count
                    published_trade_count += result.trade_count
                else:
                    record.update(outcome="REPORTED" if row["action"] == "REPORT" else "SKIPPED",
                                  reason_code=row["reason_code"], detail=row["detail"])
            except Exception as exc:
                reason, systemic = _failure(exc)
                if record["outcome"] == "PUBLISHED":
                    # Never relabel a known publication as failed because
                    # constructing its report failed.
                    raise AuditWriteError(f"Published partition metrics unavailable: {exc}") from exc
                record.update(outcome="FAILED", reason_code=reason,
                              detail=f"{type(exc).__name__}: {exc}")
                failed_count += 1
                if not systemic and on_error == "continue":
                    try:
                        expected.check(plan.data_root, source, dest)
                        if _qualified_identity() != generator:
                            raise GeneratorContextError("Git context changed after local failure")
                    except Exception as recheck:
                        systemic = True
                        record["detail"] += f"; recheck failed: {recheck}"
                        record["reason_code"] = _failure(recheck)[0]
                if systemic or on_error == "stop":
                    status, stop_reason = "STOPPED", record["reason_code"]
            record["ended_at_utc"] = utc_now()
            _event(journal, dict(event="OUTCOME", **record))
            active = None

            now = time.perf_counter()
            if progress and (now - last_progress >= 0.5 or i + 1 == len(rows) or status == "STOPPED"):
                # Progress is best effort; display failure cannot undo a write.
                try:
                    elapsed = now - started
                    remaining = (len(rows) - i - 1) * elapsed / (i + 1)
                    rate = published_source_rows / elapsed if elapsed > 0 else 0.0
                    print(f"[trades] {i+1}/{len(rows)} | published={published_count} "
                          f"failed={failed_count} | trades={published_trade_count} "
                          f"source_rows/s={rate:.0f} | elapsed={elapsed:.1f}s "
                          f"rough_eta={remaining:.1f}s", file=sys.stderr, flush=True)
                except Exception:
                    pass
                last_progress = now
            if status == "STOPPED":
                break
        if status == "COMPLETED" and any(r["outcome"] in ("FAILED", "REPORTED") for r in rows):
            status = "COMPLETED_WITH_ISSUES"
    except KeyboardInterrupt:
        status, stop_reason = "INTERRUPTED", "KEYBOARD_INTERRUPT"
        if active is not None:
            record = rows[active]
            if record["outcome"] == "NOT_RUN":
                record.update(outcome="UNKNOWN", reason_code="INTERRUPTED_IN_FLIGHT",
                              detail="Reconcile destination and lineage before resuming")
            record["ended_at_utc"] = utc_now()
            try:
                _event(journal, dict(event="OUTCOME", **record))
            except Exception as exc:
                audit_errors.append(str(exc))
    except AuditWriteError as exc:
        status, stop_reason = "STOPPED", "AUDIT_WRITE_ERROR"
        audit_errors.append(str(exc))
    finally:
        try:
            journal.close()
        except (Exception, KeyboardInterrupt) as exc:
            audit_errors.append(f"Cannot close journal: {type(exc).__name__}: {exc}")

    # Consolidate after the run. Do not retry publication or change data if
    # final audit writing fails. The in-memory report records that failure.
    elapsed = time.perf_counter() - started
    table = report_table(rows)
    summary = summarize(rows, elapsed_seconds=elapsed)
    summary.update(run_id=run_id, plan_id=plan.plan_id, run_status=status,
                   stop_reason=stop_reason, started_at_utc=started_at, ended_at_utc=utc_now())
    peak = _peak_rss_bytes()
    if peak is not None:
        summary["peak_rss_bytes"] = max(peak, summary["peak_rss_bytes"] or 0)
    try:
        journal.write_partitions(table)
    except (Exception, KeyboardInterrupt) as exc:
        audit_errors.append(f"Cannot write partitions.parquet: {type(exc).__name__}: {exc}")
    summary.update(status="AUDIT_FAILED" if audit_errors else status,
                   audit_errors=list(audit_errors))
    try:
        journal.write_summary(summary)
    except (Exception, KeyboardInterrupt) as exc:
        audit_errors.append(f"Cannot write summary.json: {type(exc).__name__}: {exc}")
        summary.update(status="AUDIT_FAILED", audit_errors=list(audit_errors))
    return GenerationReport(run_id, plan.plan_id, journal.directory, summary["status"],
                            summary, table, tuple(audit_errors))
