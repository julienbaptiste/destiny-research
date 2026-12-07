"""Persistent per-run audit trail for Trades Only orchestration.

The JSONL journal is flushed after each record, not fsynced. A final report is
published atomically per file; there is no transaction spanning the tape and
its journal. On abrupt interruption, reconcile an unmatched START with disk.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from DestinyResearch.data.common.atomic import (
    check_partition_path, close_preserving_error, publish_staged, staged_file,
)
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived.planning import GenerationPlan
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA_VERSION, TRADES_CONTRACT_VERSION


_REPORT_SCHEMA = pa.schema([
    ("product", pa.string()), ("contract", pa.string()), ("partition_date", pa.string()),
    ("source_path", pa.string()), ("destination_path", pa.string()),
    ("planned_action", pa.string()), ("freshness", pa.string()),
    ("outcome", pa.string()), ("reason_code", pa.string()), ("detail", pa.string()),
    ("started_at_utc", pa.string()), ("ended_at_utc", pa.string()),
    ("source_sha256", pa.string()), ("source_row_count", pa.uint64()),
    ("trade_count", pa.uint64()), ("trade_volume", pa.uint64()),
    ("source_size_bytes", pa.uint64()), ("output_size_bytes", pa.uint64()),
    ("quality_counters_json", pa.string()),
    ("fingerprint_seconds", pa.float64()), ("extraction_write_seconds", pa.float64()),
    ("validation_seconds", pa.float64()), ("build_elapsed_seconds", pa.float64()),
    ("peak_rss_bytes", pa.uint64()),
])


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _json_text(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True)


def _write_json(root: Path, path: Path, value: Any) -> None:
    with staged_file(root, path, overwrite=False) as tmp:
        with close_preserving_error(tmp.open("w", encoding="utf-8")) as fh:
            fh.write(_json_text(value) + "\n")
        publish_staged(root, tmp, path, overwrite=False)


def _write_parquet(root: Path, path: Path, table: pa.Table) -> None:
    with staged_file(root, path, overwrite=False) as tmp:
        pq.write_table(table, tmp, compression="zstd", write_page_checksum=True)
        publish_staged(root, tmp, path, overwrite=False)


class AuditJournal:
    """One exclusive run directory; initial artifacts precede all data writes."""

    def __init__(self, plan: GenerationPlan, run_id: str, generator: GeneratorIdentity,
                 *, started_at: str, on_error: str, compression: str,
                 dataset: str = "trades", schema_version: str = TRADES_SCHEMA_VERSION,
                 contract_version: str = TRADES_CONTRACT_VERSION,
                 extra_metadata: dict | None = None):
        if dataset not in ("trades", "ohlcv", "mbpn"):
            raise ValueError("Unsupported generation audit dataset")
        self.root = plan.data_root
        self.directory = self.root / "audits" / "generation" / dataset / run_id
        self._journal = None
        # The file-leaf checker also verifies every parent directory.
        check_partition_path(self.root, self.directory / "run.json", allow_missing=True)
        self.directory.mkdir(parents=True, exist_ok=False)
        _write_parquet(self.root, self.directory / "plan.parquet", plan.partitions)
        _write_parquet(self.root, self.directory / "plan_issues.parquet", plan.issues)
        scope = asdict(plan.scope)
        for key in ("start", "end"):
            scope[key] = scope[key].isoformat() if scope[key] is not None else None
        _write_json(self.root, self.directory / "run.json", {
            "report_version": "1.0.0", "dataset": dataset, "run_id": run_id,
            "plan_id": plan.plan_id, "plan_created_at_utc": plan.created_at_utc.isoformat(),
            "started_at_utc": started_at, "data_root": str(plan.data_root),
            "scope": scope, "mode": plan.mode, "verification": plan.verification,
            "batch_size": plan.batch_size, "compression": compression, "workers": 1,
            "on_error": on_error, "generator": asdict(generator),
            "schema_version": schema_version, "contract_version": contract_version,
            "planned_partitions": plan.partitions.num_rows,
            **({"dataset_metadata": extra_metadata} if extra_metadata is not None else {}),
        })
        path = self.directory / "events.jsonl"
        check_partition_path(self.root, path, allow_missing=True)
        self._journal = path.open("x", encoding="utf-8")

    def append(self, event: dict) -> None:
        if self._journal is None:
            raise RuntimeError("Audit journal is closed")
        self._journal.write(_json_text(event) + "\n")
        self._journal.flush()

    def close(self) -> None:
        if self._journal is not None:
            fh, self._journal = self._journal, None
            fh.close()

    def write_partitions(self, table: pa.Table) -> None:
        _write_parquet(self.root, self.directory / "partitions.parquet", table)

    def write_summary(self, summary: dict) -> None:
        _write_json(self.root, self.directory / "summary.json", summary)


def report_table(rows: list[dict]) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=_REPORT_SCHEMA)


def summarize(rows: list[dict], *, elapsed_seconds: float) -> dict:
    # Only successful publications contribute to generation metrics.
    published = [r for r in rows if r["outcome"] == "PUBLISHED"]
    # Publication may be known even when metrics construction failed.
    metrics = [r for r in published if all(r.get(field) is not None for field in (
        "source_row_count", "trade_count", "trade_volume", "source_size_bytes",
        "output_size_bytes", "quality_counters_json", "fingerprint_seconds",
        "extraction_write_seconds", "validation_seconds", "build_elapsed_seconds",
    ))]
    counts = Counter(r["outcome"] for r in rows)
    out = {k.lower(): counts[k] for k in (
        "PUBLISHED", "SKIPPED", "REPORTED", "FAILED", "UNKNOWN", "NOT_RUN",
    )}
    out["published_with_metrics"] = len(metrics)
    out["metrics_complete"] = len(metrics) == len(published)
    out["planned"] = len(rows)
    out["processed"] = len(rows) - counts["NOT_RUN"]
    for field in ("source_row_count", "trade_count", "trade_volume",
                  "source_size_bytes", "output_size_bytes"):
        out[field] = sum(r[field] for r in metrics)
    quality: Counter[str] = Counter()
    for r in metrics:
        quality.update(json.loads(r["quality_counters_json"]))
    out["quality_counters"] = dict(quality)
    for field in ("fingerprint_seconds", "extraction_write_seconds",
                  "validation_seconds", "build_elapsed_seconds"):
        out[field] = sum(r[field] for r in metrics)
    out["peak_rss_bytes"] = max((r["peak_rss_bytes"] for r in published
                                if r.get("peak_rss_bytes") is not None), default=None)
    out["elapsed_seconds"] = elapsed_seconds
    out["source_events_per_second"] = (
        out["source_row_count"] / elapsed_seconds if elapsed_seconds > 0 and out["metrics_complete"] else None
    )
    out["trade_selectivity"] = (out["trade_count"] / out["source_row_count"]
                               if out["source_row_count"] and out["metrics_complete"] else None)
    out["storage_reduction_factor"] = (out["source_size_bytes"] / out["output_size_bytes"]
                                       if out["output_size_bytes"] and out["metrics_complete"] else None)
    return out


@dataclass(frozen=True, slots=True)
class GenerationReport:
    run_id: str
    plan_id: str
    report_dir: Path
    status: str
    summary: dict
    partitions: pa.Table
    audit_errors: tuple[str, ...]

    @property
    def failures(self) -> pa.Table:
        return self.partitions.filter(pc.is_in(
            self.partitions["outcome"], value_set=pa.array(["FAILED", "UNKNOWN"])
        ))
