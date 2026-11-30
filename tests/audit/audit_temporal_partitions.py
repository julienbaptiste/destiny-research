"""Read-only footer audit of physical MBO/MBP-1 partitions.

Bounds describe observed non-null timestamps, not trading-session membership,
event completeness or duplicates. No Parquet column pages are decoded.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from config import DATA_ROOT
from ingestion.market_config import MARKET_CONFIG
from ingestion.sessions import NS_PER_DAY, regular_session_intervals, utc_day_bounds

# Match the currently materialized data products, not old/recovery directories.
LAYERS = {"mbo": "normalized", "mbp1": "reconstructed"}
CLOCKS = ("ts_event", "ts_recv")
WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MAX_UINT64 = 2**64 - 1
_SCHEMA = pa.schema([
    ("dataset", pa.string()), ("path", pa.string()),
    ("file_kind", pa.string()),
    ("provider", pa.string()), ("venue", pa.string()),
    ("product", pa.string()), ("contract", pa.string()),
    ("partition_date", pa.string()), ("weekday", pa.string()),
    ("status", pa.string()), ("error", pa.string()),
    ("file_bytes", pa.int64()), ("n_rows", pa.int64()),
    ("n_row_groups", pa.int64()), ("paired_partition", pa.bool_()),
    ("sunday_nominal_recv_relation", pa.string()),
    *[(f"{clock}_{suffix}", dtype) for clock in CLOCKS for suffix, dtype in (
        ("status", pa.string()), ("min_ns", pa.uint64()), ("max_ns", pa.uint64()),
        ("missing_groups", pa.int64()), ("invalid_groups", pa.int64()),
        ("null_count", pa.int64()), ("min_utc_day_offset", pa.int32()),
        ("max_utc_day_offset", pa.int32()), ("overlap_prior", pa.bool_()),
        ("overlap_partition_date", pa.string()), ("chronology_conflict", pa.bool_()),
        ("prior_max_partition_date", pa.string()),
    )],
])


def _iso_ns(value: int) -> str:
    """Format integer nanoseconds exactly without floating-point timestamps."""
    seconds, nanos = divmod(value, 1_000_000_000)
    dt = _EPOCH + timedelta(seconds=seconds)
    return f"{dt:%Y-%m-%dT%H:%M:%S}.{nanos:09d}Z"


def _parse_path(root: Path, dataset: str, path: Path) -> dict[str, Any]:
    """Validate all physical path components against the instrument registry."""
    parts = path.relative_to(root / LAYERS[dataset]).parts
    prefixes = ("provider=", "venue=", "product=", "contract=", "year=", "month=")
    if len(parts) != 7 or any(not part.startswith(prefix) for part, prefix in zip(parts, prefixes)):
        raise ValueError("Unexpected physical partition layout")
    provider, venue, product, contract, year, month = [
        part[len(prefix):] for part, prefix in zip(parts, prefixes)
    ]
    cfg = MARKET_CONFIG.get(product)
    if cfg is None or (provider, venue) != (cfg["provider"], cfg["exchange"]):
        raise ValueError("Unknown product or provider/venue mismatch")
    # Use the same canonical symbol resolver as the public reader.
    from DestinyResearch.data.paths import partition_path, product_from_contract
    if product_from_contract(contract) != product:
        raise ValueError("Contract/product mismatch")
    prefix, suffix = f"{contract}_", f"_{dataset}.parquet"
    if not path.name.startswith(prefix) or not path.name.endswith(suffix):
        raise ValueError("Unexpected partition filename")
    label = path.name[len(prefix):-len(suffix)]
    if len(label) != 8 or not label.isascii() or not label.isdigit():
        raise ValueError("Invalid partition date")
    day = date(int(label[:4]), int(label[4:6]), int(label[6:]))
    if (year, month) != (f"{day.year:04d}", f"{day.month:02d}") or (
        partition_path(dataset, contract, day, root) != path
    ):
        raise ValueError("Filename/date and partition directory disagree")
    return dict(provider=provider, venue=venue, product=product, contract=contract,
                partition_date=day.isoformat(), weekday=WEEKDAYS[day.weekday()])


def _clock_bounds(metadata: pq.FileMetaData, clock: str) -> dict[str, Any]:
    """Accept extrema only when every nonempty row group has valid statistics.

    Missing null counts do not invalidate min/max of non-null values, but are
    recorded as unknown. Do not silently use partial extrema.
    """
    schema = metadata.schema.to_arrow_schema()
    if schema.names.count(clock) != 1 or schema.field(clock).type != pa.uint64():
        return dict(status="invalid_clock_schema", missing_groups=0, invalid_groups=0)
    indices = [i for i in range(len(metadata.schema)) if metadata.schema.column(i).path == clock]
    if len(indices) != 1:
        return dict(status="invalid_clock_schema", missing_groups=0, invalid_groups=0)
    index = indices[0]
    missing = invalid = null_count = 0
    null_count_known = True
    minimum = maximum = None
    for i in range(metadata.num_row_groups):
        group = metadata.row_group(i)
        if not group.num_rows:
            continue
        stats = group.column(index).statistics
        if stats is None:
            missing += 1
            null_count_known = False
            continue
        n_null = stats.null_count if stats.has_null_count else None
        if n_null is None:
            null_count_known = False
        elif not 0 <= n_null <= group.num_rows:
            invalid += 1
            null_count_known = False
            continue
        else:
            null_count += n_null
        if not stats.has_min_max:
            missing += 1
            continue
        lo, hi = stats.min, stats.max
        if (type(lo) is not int or type(hi) is not int or
                not 0 <= lo <= hi <= _MAX_UINT64 or n_null == group.num_rows):
            invalid += 1
            continue
        minimum = lo if minimum is None else min(minimum, lo)
        maximum = hi if maximum is None else max(maximum, hi)

    if not metadata.num_rows:
        status = "empty"
    elif invalid or null_count:
        status = "invalid_statistics_or_nulls"
    elif missing or minimum is None:
        status = "missing_statistics"
    else:
        status = "complete"
    result = dict(status=status, missing_groups=missing, invalid_groups=invalid,
                  null_count=null_count if null_count_known else None)
    if status == "complete":
        result.update(min_ns=minimum, max_ns=maximum)
    return result


def inspect_partition(root: Path, dataset: str, path: Path) -> dict[str, Any]:
    """Read one footer and retain malformed/unreadable files in the report."""
    row = dict(dataset=dataset, path=path.relative_to(root).as_posix(),
               file_kind="canonical", status="ok")
    try:
        # Rejected-event sidecars use the canonical MBO path with a different
        # suffix. Validate every path component before excluding from the gate.
        is_rejected = dataset == "mbo" and path.name.endswith("_rejected.parquet")
        canonical = path.with_name(path.name.removesuffix("_rejected.parquet") + "_mbo.parquet") if is_rejected else path
        row.update(_parse_path(root, dataset, canonical))
        if is_rejected:
            row["file_kind"] = "rejected_sidecar"
    except (ValueError, KeyError) as exc:
        row.update(status="invalid_path", error=str(exc))
        return row
    try:
        row["file_bytes"] = path.stat().st_size
        metadata = pq.read_metadata(path)
        row.update(n_rows=metadata.num_rows, n_row_groups=metadata.num_row_groups)
        if row["file_kind"] == "rejected_sidecar":
            from ingestion.schema import REJECTED_EVENTS_SCHEMA
            if not metadata.schema.to_arrow_schema().equals(REJECTED_EVENTS_SCHEMA, check_metadata=False):
                row.update(status="invalid_sidecar_schema", error="Rejected-event schema mismatch")
            return row
        day = date.fromisoformat(row["partition_date"])
        utc = utc_day_bounds(day)
        for clock in CLOCKS:
            bounds = _clock_bounds(metadata, clock)
            if bounds["status"] == "complete":
                for edge in ("min", "max"):
                    bounds[f"{edge}_utc_day_offset"] = (
                        (bounds[f"{edge}_ns"] - utc.start_ns) // NS_PER_DAY
                    )
            row.update({f"{clock}_{key}": value for key, value in bounds.items()})
        # Compare Sunday UTC envelopes to the NOMINAL Monday Globex template.
        # Recovery snapshots, status messages and holiday exceptions may differ.
        if (row["weekday"] == "Sun" and
                MARKET_CONFIG[row["product"]]["session_profile"] == "CME_EQUITY"):
            if row["ts_recv_status"] == "complete":
                nominal, = regular_session_intervals(row["product"], day + timedelta(days=1))
                lo, hi = row["ts_recv_min_ns"], row["ts_recv_max_ns"]
                row["sunday_nominal_recv_relation"] = (
                    "inside_nominal_monday" if nominal.start_ns <= lo <= hi < nominal.end_ns
                    else "outside_nominal_monday"
                )
            else:
                row["sunday_nominal_recv_relation"] = "bounds_unavailable"
    except (OSError, ValueError, TypeError, OverflowError, pa.ArrowException) as exc:
        # Keep the error and any already collected metadata; no row scan fallback.
        row.update(status="footer_error", error=f"{type(exc).__name__}: {exc}")
    return row


def _partition_key(row: dict) -> tuple:
    return tuple(row[k] for k in ("provider", "venue", "product", "contract", "partition_date"))


def annotate(rows: list[dict]) -> dict:
    """Compare physical keys and inclusive observed envelopes per instrument."""
    valid = [r for r in rows if r.get("partition_date") and r.get("file_kind") != "rejected_sidecar"]
    keys = {d: {_partition_key(r) for r in valid if r["dataset"] == d} for d in LAYERS}
    for r in valid:
        other = "mbp1" if r["dataset"] == "mbo" else "mbo"
        r["paired_partition"] = _partition_key(r) in keys[other]

    groups = defaultdict(list)
    for r in valid:
        groups[(r["dataset"], *(_partition_key(r)[:-1]))].append(r)
    for group in groups.values():
        group.sort(key=lambda r: r["partition_date"])
        for clock in CLOCKS:
            previous_max = previous_date = None
            previous_unknown = False
            known_envelopes = []
            for r in group:
                status = r.get(f"{clock}_status") if r["status"] == "ok" else None
                if status == "empty":
                    continue
                if status != "complete":
                    previous_unknown = True
                    continue
                lo, hi = r[f"{clock}_min_ns"], r[f"{clock}_max_ns"]
                # A reversed but disjoint envelope is a chronology conflict,
                # not an actual envelope intersection. Compare inclusive extrema.
                conflict = previous_max is not None and lo <= previous_max
                if conflict:
                    r[f"{clock}_chronology_conflict"] = True
                    r[f"{clock}_prior_max_partition_date"] = previous_date
                elif not previous_unknown:
                    r[f"{clock}_chronology_conflict"] = False

                if conflict:
                    match = next((label for old_lo, old_hi, label in reversed(known_envelopes)
                                  if lo <= old_hi and old_lo <= hi), None)
                    if match is not None:
                        r[f"{clock}_overlap_prior"] = True
                        r[f"{clock}_overlap_partition_date"] = match
                    elif not previous_unknown:
                        r[f"{clock}_overlap_prior"] = False
                elif not previous_unknown:
                    r[f"{clock}_overlap_prior"] = False

                # The fast path is linear for chronological files. Only
                # chronology conflicts inspect earlier known envelopes.
                known_envelopes.append((lo, hi, r["partition_date"]))
                if previous_max is None or hi > previous_max:
                    previous_max, previous_date = hi, r["partition_date"]

    differences = {}
    for d, other in (("mbo", "mbp1"), ("mbp1", "mbo")):
        diff = sorted(keys[d] - keys[other])
        differences[f"{d}_only"] = {"count": len(diff), "examples": [list(k) for k in diff[:20]]}
    return differences


def _weekly_labels(labels: set[str]) -> dict:
    """Group dates by Sunday-start UTC week, not ISO Monday-start week."""
    weeks = defaultdict(set)
    for label in labels:
        day = date.fromisoformat(label)
        sunday = day - timedelta(days=(day.weekday() + 1) % 7)
        weeks[sunday].add(day.weekday())
    return {
        "weeks_observed": len(weeks),
        "distinct_dates_per_week": dict(sorted(Counter(len(days) for days in weeks.values()).items())),
        "sunday_through_friday_weeks": sum(days == {6, 0, 1, 2, 3, 4} for days in weeks.values()),
    }


def _summarize_group(rows: list[dict]) -> dict:
    labels = {r["partition_date"] for r in rows}
    sunday = [r for r in rows if r["weekday"] == "Sun"]
    result = {
        "files": len(rows),
        "rows_in_readable_footers": sum(r.get("n_rows", 0) for r in rows),
        "distinct_partition_dates": len(labels),
        "first_partition_date": min(labels),
        "last_partition_date": max(labels),
        "weekday_files": dict(Counter(r["weekday"] for r in rows)),
        "weekday_distinct_dates": dict(Counter(WEEKDAYS[date.fromisoformat(d).weekday()] for d in labels)),
        "weekly_labels": _weekly_labels(labels),
        "sunday_files": len(sunday),
        "sunday_nominal_recv_relation": dict(Counter(
            r["sunday_nominal_recv_relation"] for r in sunday if r.get("sunday_nominal_recv_relation")
        )),
        "sunday_examples": [
            {"contract": r["contract"], "partition_date": r["partition_date"],
             **{f"{c}_{e}_utc": _iso_ns(r[f"{c}_{e}_ns"])
                for c in CLOCKS for e in ("min", "max") if r.get(f"{c}_{e}_ns") is not None}}
            for r in sorted(sunday, key=lambda x: (x["partition_date"], x["contract"]))[:5]
        ],
    }
    for clock in CLOCKS:
        complete = [r for r in rows if r["status"] == "ok" and r.get(f"{clock}_status") == "complete"]
        outside = [r for r in complete if r[f"{clock}_min_utc_day_offset"] < 0 or
                   r[f"{clock}_max_utc_day_offset"] > 0]
        overlap = [r for r in complete if r.get(f"{clock}_overlap_prior") is True]
        result[clock] = {
            "status_counts": dict(Counter(r.get(f"{clock}_status", "unavailable") for r in rows)),
            "previous_utc_day_files": sum(r[f"{clock}_min_utc_day_offset"] < 0 for r in complete),
            "next_utc_day_files": sum(r[f"{clock}_max_utc_day_offset"] > 0 for r in complete),
            "outside_utc_day_files": len(outside),
            "min_day_offset_histogram": dict(Counter(r[f"{clock}_min_utc_day_offset"] for r in complete)),
            "max_day_offset_histogram": dict(Counter(r[f"{clock}_max_utc_day_offset"] for r in complete)),
            "known_overlap_candidates": len(overlap),
            "known_chronology_conflicts": sum(r.get(f"{clock}_chronology_conflict") is True for r in complete),
            "unknown_overlap_status": sum(r.get(f"{clock}_overlap_prior") is None for r in complete),
            "outside_examples": [
                {"contract": r["contract"], "partition_date": r["partition_date"],
                 "min_utc": _iso_ns(r[f"{clock}_min_ns"]), "max_utc": _iso_ns(r[f"{clock}_max_ns"])}
                for r in outside[:5]
            ],
            "overlap_examples": [
                {"contract": r["contract"], "partition_date": r["partition_date"],
                 "overlap_partition_date": r[f"{clock}_overlap_partition_date"]}
                for r in overlap[:5]
            ],
        }
    return result


def audit(root: Path, *, progress: bool = False) -> tuple[list[dict], dict]:
    """Inspect active layers sequentially; retain O(number of files) metadata."""
    root = root.resolve()
    rows = []
    missing_layers = []
    for dataset, layer in LAYERS.items():
        directory = root / layer
        if not directory.is_dir():
            missing_layers.append(layer)
            continue
        # Sort paths for reproducibility and HDD locality, never scan old layers.
        for path in sorted(directory.rglob("*.parquet")):
            rows.append(inspect_partition(root, dataset, path))
            if progress and len(rows) % 500 == 0:
                print(f"Inspected {len(rows):,} Parquet footers", flush=True)

    differences = annotate(rows)
    canonical = [r for r in rows if r["file_kind"] == "canonical"]
    sidecars = [r for r in rows if r["file_kind"] == "rejected_sidecar"]
    groups = defaultdict(list)
    for r in canonical:
        if r.get("product"):
            groups[(r["dataset"], r["provider"], r["venue"], r["product"])].append(r)
    incomplete = [
        r for r in canonical if r["status"] != "ok" or any(
            r.get(f"{clock}_status") not in ("complete", "empty") for clock in CLOCKS
        )
    ]
    sidecar_errors = [r for r in sidecars if r["status"] != "ok"]
    counts = {d: sum(r["dataset"] == d for r in canonical) for d in LAYERS}
    summary = {
        "audit_version": "r0.4.c.1-v2",
        "scope": "canonical MBO/MBP-1 partitions and separately classified rejected-event sidecars",
        "rejected_sidecars": {
            "files": len(sidecars),
            "rows_in_readable_footers": sum(r.get("n_rows", 0) for r in sidecars),
            "status_counts": dict(Counter(r["status"] for r in sidecars)),
            "files_by_product": dict(Counter(r["product"] for r in sidecars)),
            "errors": [{"path": r["path"], "error": r.get("error")} for r in sidecar_errors],
        },
        "limitations": [
            "Footer extrema describe observed non-null timestamps, not event completeness.",
            "Envelope overlap is a candidate for targeted scans, not proof of duplicate events.",
            "Chronology conflicts include disjoint inverted envelopes and equal boundaries.",
            "Sunday comparisons use nominal Monday CME hours, not a verified holiday calendar.",
            "Weekly labels count observed distinct physical dates; edge weeks may be partial.",
            "No raw-source comparison, actual trading-date assignment or calendar qualification.",
        ],
        "files_by_dataset": counts,
        "missing_layers": missing_layers,
        "products_without_files": {
            d: sorted(set(MARKET_CONFIG) - {r["product"] for r in rows
                                           if r["dataset"] == d and r.get("product")})
            for d in LAYERS
        },
        "file_status_counts": dict(Counter(r["status"] for r in rows)),
        "incomplete_files": len(incomplete),
        "incomplete_examples": [
            {k: r.get(k) for k in ("dataset", "path", "status", "error", "ts_event_status", "ts_recv_status")}
            for r in incomplete[:20]
        ],
        "partition_key_differences": differences,
        "metadata_audit_complete": not missing_layers and all(counts.values()) and not incomplete and not sidecar_errors,
        "groups": [
            dict(dataset=d, provider=p, venue=v, product=product, **_summarize_group(group))
            for (d, p, v, product), group in sorted(groups.items())
        ],
    }
    return rows, summary


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=DATA_ROOT)
    parser.add_argument("--output-dir", type=Path, required=True,
                        help="New directory for the two reports; must not already exist.")
    args = parser.parse_args()
    root, output = args.data_root.resolve(), args.output_dir.resolve()
    if output == root or any(output.is_relative_to(root / layer) for layer in LAYERS.values()):
        parser.error("Output must be outside the active dataset layers")
    if output.exists():
        parser.error("Output directory already exists; choose a fresh report directory")
    if not root.is_dir():
        parser.error(f"Data root is not a directory: {root}")

    rows, summary = audit(root, progress=True)
    output.mkdir(parents=True, exist_ok=False)
    pq.write_table(pa.Table.from_pylist(rows, schema=_SCHEMA),
                   output / "partition_audit.parquet", compression="zstd")
    (output / "partition_audit_summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(f"\nFiles: {summary['files_by_dataset']}")
    print(f"Incomplete canonical files: {summary['incomplete_files']}")
    print(f"Rejected-event sidecars: {summary['rejected_sidecars']}")
    print(f"Partition key differences: { {k: v['count'] for k, v in summary['partition_key_differences'].items()} }")
    for group in summary["groups"]:
        print(f"{group['dataset']:4s} {group['product']:5s} "
              f"files={group['files']:5d} dates={group['distinct_partition_dates']:4d} "
              f"Sunday={group['sunday_files']:4d} "
              f"recv_outside={group['ts_recv']['outside_utc_day_files']:4d} "
              f"recv_overlap={group['ts_recv']['known_overlap_candidates']:4d}")
    print(f"Reports: {output}")
    # Nonzero means the metadata audit is incomplete, not that overlap or
    # Sunday labels are necessarily market-data defects.
    return 0 if summary["metadata_audit_complete"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
