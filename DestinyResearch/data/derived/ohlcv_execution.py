"""Execute only an explicitly approved OHLCV plan, sequentially.

Full source discovery is refreshed before audit or data writes. Per-contract
inventory is rechecked at each build's publication gate; unrelated contracts
are not rescanned per bar file. This is not a lock or a corpus transaction.
"""
from __future__ import annotations

from dataclasses import asdict, replace
import json
import sys
import time
from typing import Literal
from uuid import uuid4

import pyarrow as pa

from DestinyResearch.data.common.lineage import SourceChangedError, SourceStat
from DestinyResearch.data.paths import ohlcv_partition_path, parse_date
from . import build_ohlcv as builder
from .build_trades import BuildPreconditionError, GeneratorContextError, partition_snapshot, _peak_rss_bytes
from .ohlcv_reporting import summarize_ohlcv
from .execution import AuditWriteError, _event, _failure
from .ohlcv_freshness import FreshnessContext
from .ohlcv_metadata import dependency_manifest
from .ohlcv_planning import OHLCVPlan, _PLAN_SCHEMA, _digest, _keys
from .reporting import AuditJournal, GenerationReport, utc_now
from .schemas import OHLCV_CONTRACT_VERSION, OHLCV_SCHEMA_VERSION
from .temporal_index import _discover, publish_temporal_index, refresh_temporal_index


_REPORT_SCHEMA = pa.schema([
    ("product", pa.string()), ("contract", pa.string()), ("utc_date", pa.string()),
    ("interval", pa.string()), ("destination_path", pa.string()),
    ("planned_action", pa.string()), ("freshness", pa.string()), ("outcome", pa.string()),
    ("reason_code", pa.string()), ("detail", pa.string()),
    ("started_at_utc", pa.string()), ("ended_at_utc", pa.string()),
    ("dependencies_sha256", pa.string()), ("revisions_sha256", pa.string()),
    ("dependency_manifest_json", pa.string()),
    ("bar_count", pa.uint64()), ("input_size_bytes", pa.uint64()),
    ("output_size_bytes", pa.uint64()), ("statistics_json", pa.string()),
    ("fingerprint_seconds", pa.float64()), ("aggregation_seconds", pa.float64()),
    ("write_seconds", pa.float64()), ("validation_seconds", pa.float64()),
    ("build_elapsed_seconds", pa.float64()), ("peak_rss_bytes", pa.uint64()),
])


def _normalize_entries(entries):
    # A full rescan upgrades stat-only cache observations. All other fields
    # including exact date sets and stat snapshots must still match approval.
    return tuple(replace(e, verification_status="HASH_VERIFIED")
                 if e.verification_status == "STAT_MATCH" else e for e in entries)


def _output_signature(context):
    return {key: (o.snapshot, o.status, o.footer) for key,o in context.outputs.outputs.items()}


def _validate_plan(plan, confirm_plan_id):
    if not isinstance(plan, OHLCVPlan):
        raise TypeError("Expected OHLCVPlan from plan_ohlcv()")
    if not isinstance(confirm_plan_id, str) or confirm_plan_id != plan.plan_id:
        raise ValueError("Explicit confirmation must match plan.plan_id")
    if not plan.partitions.schema.equals(_PLAN_SCHEMA, check_metadata=True):
        raise ValueError("Unexpected OHLCV plan schema")
    if _digest(plan) != plan.plan_id:
        raise ValueError("OHLCV plan contents differ from approved plan ID")
    if not plan.executable:
        raise ValueError("OHLCV plan is not executable; resolve issues or replan")
    root = plan.data_root
    if root.resolve(strict=True) != root or not root.is_dir():
        raise BuildPreconditionError("Approved data root is no longer canonical")
    if plan.context.index.root != root:
        raise ValueError("Plan context root mismatch")
    # Full discovery even for quick plans; no silent expansion of the keys
    # or promotion of an approved SKIP into a rebuild. A changed observation
    # invalidates approval instead of authorizing a different plan.
    current = refresh_temporal_index(data_root=root, verification="full", batch_size=plan.batch_size)
    previous = plan.context.index
    if (not current.discovery_complete or current.inventory != previous.inventory
            or current.previous_index != previous.previous_index
            or current.previous_entries != previous.previous_entries
            or _normalize_entries(current.entries) != _normalize_entries(previous.entries)
            or current.issues != previous.issues):
        raise BuildPreconditionError("Tape discovery or temporal coverage changed; replan")
    context = FreshnessContext.from_index(current)
    if (not context.outputs.discovery_complete
            or _output_signature(context) != _output_signature(plan.context)):
        raise BuildPreconditionError("OHLCV inventory changed; replan")
    rows = plan.partitions.to_pylist()
    keys = tuple((row["contract"], parse_date(row["utc_date"]), row["interval"]) for row in rows)
    if keys != _keys(context, plan.scope, plan.intervals):
        raise BuildPreconditionError("Approved target key set changed; replan")
    prepared = []
    for row, (contract, day, interval) in zip(rows, keys):
        entries = current.resolve(contract, day)
        if not entries:
            raise BuildPreconditionError("Approved target has no current evidence")
        manifest = dependency_manifest(contract, (e.dependency for e in entries))
        dest = ohlcv_partition_path(contract, day, interval, root)
        snapshot = SourceStat(**row["destination_stat"]) if row["destination_stat"] else None
        if (row["destination_path"] != dest.relative_to(root).as_posix()
                or row["dependency_manifest_json"] != manifest.canonical_json
                or row["revisions_sha256"] != manifest.revisions_sha256
                or row["source_paths"] != [d.path for d in manifest.dependencies]
                or row["source_dates"] != [d.physical_date for d in manifest.dependencies]
                or row["source_count"] != len(manifest.dependencies)
                or row["action"] not in ("BUILD", "REBUILD", "SKIP", "REPORT")
                or (snapshot is None) != (row["freshness"] == "MISSING")
                or partition_snapshot(root, dest) != snapshot):
            raise BuildPreconditionError("Approved partition preconditions changed; replan")
        prepared.append((row, day, dest, snapshot, manifest.dependencies))
    return current, prepared


def _check_contract(root, contract, expected_inventory, destination, expected_destination):
    found, issues = _discover(root, contract=contract)
    actual = tuple(sorted((p, snapshot) for p, (_, snapshot) in found.items()))
    if issues or actual != expected_inventory:
        raise BuildPreconditionError(f"Contract tape inventory changed: {contract}; replan")
    if partition_snapshot(root, destination) != expected_destination:
        raise BuildPreconditionError(f"Approved destination changed: {destination}; replan")


def _initial_outcome(row):
    return {**{k: row[k] for k in ("product", "contract", "utc_date", "interval",
                                    "destination_path", "freshness")},
            "planned_action": row["action"], "outcome": "NOT_RUN",
            "reason_code": "NOT_ATTEMPTED", "detail": ""}


def _metrics(result):
    return dict(dependencies_sha256=result.dependencies_sha256,
                revisions_sha256=result.revisions_sha256, bar_count=result.bar_count,
                dependency_manifest_json=dependency_manifest(result.contract, result.dependencies).canonical_json,
                input_size_bytes=result.input_size_bytes, output_size_bytes=result.output_size_bytes,
                statistics_json=json.dumps(asdict(result.stats), sort_keys=True),
                fingerprint_seconds=result.fingerprint_seconds,
                aggregation_seconds=result.aggregation_seconds, write_seconds=result.write_seconds,
                validation_seconds=result.validation_seconds,
                build_elapsed_seconds=result.elapsed_seconds, peak_rss_bytes=result.peak_rss_bytes)


def execute_ohlcv_plan(
    plan: OHLCVPlan, *, confirm_plan_id: str, progress: bool = True,
    on_error: Literal["stop", "continue"] = "stop", compression: str = "zstd",
) -> GenerationReport:
    """Execute a frozen plan, retaining per-partition outcomes on interruption.

    Replanning is mandatory after mutations. Local partition validation errors
    may be continued only by explicit opt-in; system, source-context and audit
    errors stop. No competing or upstream writers may run concurrently.
    """
    if type(progress) is not bool or on_error not in ("stop", "continue"):
        raise ValueError("Invalid execution controls")
    if not isinstance(compression, str):
        raise ValueError("Invalid compression codec")
    codec = compression.lower()
    if codec in ("none", "uncompressed"):
        compression = "NONE"
    elif codec in ("snappy", "gzip", "brotli", "zstd", "lz4") and pa.Codec.is_available(codec):
        compression = codec
    else:
        raise ValueError(f"Unavailable compression codec: {compression}")
    started = time.perf_counter()
    started_at = utc_now()
    current, prepared = _validate_plan(plan, confirm_plan_id)
    generator = builder._qualified_identity()
    root = plan.data_root
    grouped = {}
    for entry in current.entries:
        dep = entry.dependency
        snap = current.source_snapshot(dep.path)
        if snap is not None:
            grouped.setdefault(dep.contract, []).append((dep.path, snap))
    grouped = {contract: tuple(sorted(items)) for contract, items in grouped.items()}
    run_id = uuid4().hex
    try:
        journal = AuditJournal(plan, run_id, generator, started_at=started_at,
                               on_error=on_error, compression=compression, dataset="ohlcv",
                               schema_version=OHLCV_SCHEMA_VERSION,
                               contract_version=OHLCV_CONTRACT_VERSION,
                               extra_metadata={"intervals": plan.intervals})
    except Exception as exc:
        raise AuditWriteError(f"Cannot initialize OHLCV audit; no generation attempted: {exc}") from exc

    rows = [_initial_outcome(item[0]) for item in prepared]
    status, stop_reason = "COMPLETED", None
    audit_errors = []
    active = None
    index_status = "NOT_PUBLISHED"
    last_progress = started

    try:
        # A known invalid source outside this approved scope may prevent
        # publishing the global cache, but must not authorize its deletion.
        if all(i.code == "SOURCE_MISSING" for i in current.issues):
            _event(journal, dict(event="INDEX_START", at_utc=utc_now()))
            try:
                publish_temporal_index(current)
                index_status = "PUBLISHED"
            except Exception:
                index_status = "UNKNOWN"
                raise
            _event(journal, dict(event="INDEX_OUTCOME", at_utc=utc_now(), outcome=index_status))
        else:
            index_status = "SKIPPED_UNRESOLVED_SOURCE"
            _event(journal, dict(event="INDEX_OUTCOME", at_utc=utc_now(), outcome=index_status))

        for i, (row, day, destination, expected_dest, dependencies) in enumerate(prepared):
            record = rows[i]
            contract = row["contract"]

            def precondition():
                _check_contract(root, contract, grouped.get(contract, ()), destination, expected_dest)

            _event(journal, dict(event="START", at_utc=utc_now(), contract=contract,
                                 utc_date=row["utc_date"], interval=row["interval"], action=row["action"]))
            active = i
            record["started_at_utc"] = utc_now()
            try:
                if row["action"] in ("BUILD", "REBUILD"):
                    result = builder.build_ohlcv_partition(
                        contract, day, row["interval"], source_dates=row["source_dates"],
                        data_root=root, batch_size=plan.batch_size, compression=compression,
                        overwrite=row["action"] == "REBUILD", expected_dependencies=dependencies,
                        _precondition=precondition, _generator=generator)
                    # Mark known publication before any reporting operation.
                    record.update(outcome="PUBLISHED", reason_code="VALIDATED_AND_PUBLISHED")
                    record.update(_metrics(result))
                else:
                    precondition()
                    if builder._qualified_identity() != generator:
                        raise GeneratorContextError("Git context changed during OHLCV run")
                    record.update(outcome="REPORTED" if row["action"] == "REPORT" else "SKIPPED",
                                  reason_code=row["reason_code"], detail=row["detail"])
            except Exception as exc:
                if record["outcome"] == "PUBLISHED":
                    raise AuditWriteError(f"Published OHLCV metrics unavailable: {exc}") from exc
                reason, systemic = _failure(exc)
                record.update(outcome="FAILED", reason_code=reason,
                              detail=f"{type(exc).__name__}: {exc}")
                if not systemic and on_error == "continue":
                    try:
                        precondition()
                        if builder._qualified_identity() != generator:
                            raise GeneratorContextError("Git context changed after local failure")
                    except Exception as recheck:
                        systemic = True
                        record["reason_code"] = _failure(recheck)[0]
                        record["detail"] += f"; recheck failed: {recheck}"
                if systemic or on_error == "stop":
                    status, stop_reason = "STOPPED", record["reason_code"]
            record["ended_at_utc"] = utc_now()
            _event(journal, dict(event="OUTCOME", **record))
            active = None
            now = time.perf_counter()
            if progress and (now-last_progress >= 0.5 or i+1 == len(rows) or status == "STOPPED"):
                try:
                    print(f"[ohlcv] {i+1}/{len(rows)} | elapsed={now-started:.1f}s | "
                          f"{contract} {day} {row['interval']} {record['outcome']}",
                          file=sys.stderr, flush=True)
                except Exception:
                    pass
                last_progress = now
            if status == "STOPPED":
                break

        if status == "COMPLETED":
            # Catch changes in other contracts/new instruments during the run.
            # Already published partitions remain published; no corpus rollback.
            found, issues = _discover(root)
            if builder._qualified_identity() != generator:
                raise GeneratorContextError("Git context changed before run completion")
            if issues or tuple(sorted((p,s) for p,(_,s) in found.items())) != current.inventory:
                status, stop_reason = "STOPPED", "DISCOVERY_CHANGED"
            elif any(r["outcome"] in ("FAILED", "REPORTED") for r in rows):
                status = "COMPLETED_WITH_ISSUES"
    except KeyboardInterrupt:
        status, stop_reason = "INTERRUPTED", "KEYBOARD_INTERRUPT"
        if active is not None:
            record = rows[active]
            if record["outcome"] == "NOT_RUN":
                record.update(outcome="UNKNOWN", reason_code="INTERRUPTED_IN_FLIGHT",
                              detail="Reconcile disk before resuming")
            record["ended_at_utc"] = utc_now()
            try:
                _event(journal, dict(event="OUTCOME", **record))
            except Exception as exc:
                audit_errors.append(str(exc))
    except AuditWriteError as exc:
        status, stop_reason = "STOPPED", "AUDIT_WRITE_ERROR"
        audit_errors.append(str(exc))
    except Exception as exc:
        status, stop_reason = "STOPPED", _failure(exc)[0]
        try:
            _event(journal, dict(event="RUN_ERROR", at_utc=utc_now(),
                                 reason_code=stop_reason, detail=f"{type(exc).__name__}: {exc}"))
        except Exception as audit_exc:
            audit_errors.append(str(audit_exc))
    finally:
        try:
            journal.close()
        except (Exception, KeyboardInterrupt) as exc:
            audit_errors.append(f"Cannot close journal: {exc}")

    table = pa.Table.from_pylist(rows, schema=_REPORT_SCHEMA)
    summary = summarize_ohlcv(rows, elapsed_seconds=time.perf_counter()-started)
    peak = _peak_rss_bytes()
    if peak is not None:
        summary["peak_rss_bytes"] = max(peak, summary["peak_rss_bytes"] or 0)
    if status == "COMPLETED" and not summary["unique_population_consistent"]:
        status, stop_reason = "COMPLETED_WITH_ISSUES", "METRIC_POPULATION_MISMATCH"
    summary.update(run_id=run_id, plan_id=plan.plan_id, run_status=status,
                   stop_reason=stop_reason, index_status=index_status,
                   started_at_utc=started_at, ended_at_utc=utc_now())
    try:
        journal.write_partitions(table)
    except (Exception, KeyboardInterrupt) as exc:
        audit_errors.append(f"Cannot write partitions.parquet: {exc}")
    summary.update(status="AUDIT_FAILED" if audit_errors else status, audit_errors=list(audit_errors))
    try:
        journal.write_summary(summary)
    except (Exception, KeyboardInterrupt) as exc:
        audit_errors.append(f"Cannot write summary.json: {exc}")
        summary.update(status="AUDIT_FAILED", audit_errors=list(audit_errors))
    return GenerationReport(run_id, plan.plan_id, journal.directory, summary["status"],
                            summary, table, tuple(audit_errors))
