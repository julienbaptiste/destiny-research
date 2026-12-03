"""Exact run-level metrics for known OHLCV publications.

Counters summed across partitions are workload metrics: the same tape and
target-day population can appear at several frequencies or adjacent dates.
Unique tape revisions and target-day populations are reported separately.
No run metric implies historical or upstream acquisition completeness.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import json
from typing import Iterable


_POPULATIONS = ("scanned", "target", "eligible", "excluded", "late")
_PHASES = ("fingerprint_seconds", "aggregation_seconds", "write_seconds",
           "validation_seconds", "build_elapsed_seconds")
_BYTES = ("bar_count", "input_size_bytes", "output_size_bytes")
_OUTCOMES = ("PUBLISHED", "SKIPPED", "REPORTED", "FAILED", "UNKNOWN", "NOT_RUN")


def _complete(row: dict) -> bool:
    return all(row.get(k) is not None for k in (
        *_PHASES, *_BYTES, "statistics_json", "dependency_manifest_json",
    ))


def _rate(n: int, elapsed: float, complete: bool) -> float | None:
    return n/elapsed if complete and elapsed > 0 else None


def _summarize(rows: list[dict], *, elapsed_seconds: float | None) -> dict:
    counts = Counter(row["outcome"] for row in rows)
    published = [r for r in rows if r["outcome"] == "PUBLISHED"]
    complete = [r for r in published if _complete(r)]
    metrics_complete = len(complete) == len(published)
    out = {k.lower(): counts[k] for k in _OUTCOMES}
    out.update(planned=len(rows), processed=len(rows)-counts["NOT_RUN"],
               blocked=0, published_with_metrics=len(complete),
               metrics_complete=metrics_complete)
    population = {k: {"count": 0, "volume": 0} for k in _POPULATIONS}
    reasons = defaultdict(lambda: {"count": 0, "volume": 0})
    tapes = {}
    targets = {}
    consistent = True
    unreliable = 0
    for row in complete:
        stats = json.loads(row["statistics_json"])
        for name in _POPULATIONS:
            for field in ("count", "volume"):
                population[name][field] += stats[name][field]
        for name, pair in stats["by_reason"]:
            for field in ("count", "volume"):
                reasons[name][field] += pair[field]
        unreliable += stats["n_unreliable_ts_recv"]
        # Exclude frequency-specific late diagnostics from unique targets.
        target = {name: stats[name] for name in ("target", "eligible", "excluded")}
        target["by_reason"] = dict(stats["by_reason"])
        key = (row["contract"], row["utc_date"])
        if key in targets and targets[key] != target:
            consistent = False
        targets[key] = target
        for dep in json.loads(row["dependency_manifest_json"]):
            key = (dep["path"], dep["sha256"])
            facts = (dep["row_count"], dep["size_bytes"])
            if key in tapes and tapes[key] != facts:
                consistent = False
            tapes[key] = facts

    out["population"] = population
    out["exclusion_reasons"] = dict(sorted(reasons.items()))
    out["n_unreliable_ts_recv"] = unreliable
    out["unique_population_consistent"] = consistent
    # Incomplete publication metrics must not masquerade as complete unique
    # totals. Preserve observed workload counters for diagnosis instead.
    if consistent and metrics_complete:
        out["unique_tape_revisions"] = len(tapes)
        out["unique_tape_rows"] = sum(x[0] for x in tapes.values())
        out["unique_tape_bytes"] = sum(x[1] for x in tapes.values())
        out["unique_target_days"] = len(targets)
        out["unique_target_population"] = {
            name: {field: sum(t[name][field] for t in targets.values())
                   for field in ("count", "volume")}
            for name in ("target", "eligible", "excluded")}
    else:
        for name in ("unique_tape_revisions", "unique_tape_rows", "unique_tape_bytes",
                     "unique_target_days", "unique_target_population"):
            out[name] = None
    for field in _BYTES + _PHASES:
        out[field] = sum(r[field] for r in complete)
    out["peak_rss_bytes"] = max((r["peak_rss_bytes"] for r in published
                                if r.get("peak_rss_bytes") is not None), default=None)
    out["elapsed_seconds"] = elapsed_seconds
    out["scanned_prints_per_build_second"] = _rate(
        population["scanned"]["count"], out["build_elapsed_seconds"], metrics_complete)
    out["bars_per_build_second"] = _rate(
        out["bar_count"], out["build_elapsed_seconds"], metrics_complete)
    if elapsed_seconds is not None:
        out["scanned_prints_per_second"] = _rate(
            population["scanned"]["count"], elapsed_seconds, metrics_complete)
        out["bars_per_second"] = _rate(out["bar_count"], elapsed_seconds, metrics_complete)
    return out


def summarize_ohlcv(rows: Iterable[dict], *, elapsed_seconds: float) -> dict:
    """Return exact Python-integer totals and independent group summaries."""
    records = list(rows)
    out = _summarize(records, elapsed_seconds=elapsed_seconds)
    for name in ("product", "contract", "interval"):
        groups = defaultdict(list)
        for row in records:
            groups[row[name]].append(row)
        out["by_"+name] = {
            key: _summarize(group, elapsed_seconds=None)
            for key, group in sorted(groups.items())
        }
    return out
