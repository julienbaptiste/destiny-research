"""Targeted row-level diagnostics after the R0.4.C.1 footer audit.

Select a bounded, deterministic sample from the audit report, not a front
contract or a statistically representative sample. Read only four columns
from each MBO file; never alter historical datasets.
"""
from __future__ import annotations

import argparse
from datetime import date, time, timedelta
import json
from pathlib import Path
import sys

import duckdb
import pyarrow.parquet as pq

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from config import DATA_ROOT
from DestinyResearch.data.paths import partition_path
from ingestion.schema import Flags
from ingestion.sessions import (
    hkex_after_hours_interval, local_boundary_ns, regular_session_intervals,
    utc_day_bounds,
)

CME_PRODUCTS = ("ES", "NIY", "NKD")
HKEX_PRODUCTS = ("HSI", "MHI", "HHI", "MCH")
HKEX_DATES = ("2026-02-03", "2026-02-16", "2026-02-17", "2026-02-18", "2026-02-19")


def select_samples(rows: list[dict]) -> list[tuple[dict, list[str]]]:
    """Select largest informative files and small nonempty-MBO/empty-MBP pairs."""
    canonical = [r for r in rows if r["status"] == "ok" and
                 r.get("file_kind", "canonical") == "canonical" and r.get("partition_date")]
    mbp = {(r["contract"], r["partition_date"]): r for r in canonical if r["dataset"] == "mbp1"}
    mbo = [r for r in canonical if r["dataset"] == "mbo" and r.get("n_rows", 0) > 0]
    selected = {}

    def add(candidates, reason, *, largest=True):
        if not candidates:
            return
        r = sorted(candidates, key=lambda x: (
            -x["n_rows"] if largest else x["n_rows"], x["path"]
        ))[0]
        if r["path"] not in selected:
            selected[r["path"]] = (r, [])
        selected[r["path"]][1].append(reason)

    for product in CME_PRODUCTS:
        group = [r for r in mbo if r["product"] == product]
        add([r for r in group if (r.get("ts_event_min_utc_day_offset") or 0) < 0],
            "prior_utc_event")
        add([r for r in group if r["weekday"] == "Sun" and
             (mbp.get((r["contract"], r["partition_date"]), {}).get("n_rows") or 0) > 0],
            "sunday_nonempty_mbp")
        add([r for r in group if
             mbp.get((r["contract"], r["partition_date"]), {}).get("n_rows") == 0],
            "empty_mbp", largest=False)
    for product in HKEX_PRODUCTS:
        for label in HKEX_DATES:
            add([r for r in mbo if r["product"] == product and r["partition_date"] == label],
                "hkex_regular_control" if label == HKEX_DATES[0] else "hkex_holiday_check")
    return list(selected.values())


def _phase_sql(product: str, day: date) -> str:
    """Classify receive timestamps by ordinary-day envelopes, not actual market status."""
    if product in CME_PRODUCTS:
        if day.weekday() == 6:
            monday, = regular_session_intervals(product, day + timedelta(days=1))
            return f"CASE WHEN ts_recv < {monday.start_ns} THEN 'before_nominal_open' ELSE 'after_nominal_open' END"
        return "'not_sunday'"
    morning, afternoon = regular_session_intervals(product, day)
    evening = hkex_after_hours_interval(day)
    # Half-day futures close at 12:30 local, not the ordinary 12:00 break.
    if day == date(2026, 2, 16):
        morning_end = local_boundary_ns(day, time(12, 30), "Asia/Hong_Kong")
    else:
        morning_end = morning.end_ns
    return f"""CASE
        WHEN ts_recv < {morning.start_ns} THEN 'before_day_open'
        WHEN ts_recv < {morning_end} THEN 'morning'
        WHEN ts_recv < {afternoon.start_ns} THEN 'lunch_gap'
        WHEN ts_recv < {afternoon.end_ns} THEN 'afternoon'
        WHEN ts_recv < {evening.start_ns} THEN 'before_evening_open'
        WHEN ts_recv < {evening.end_ns} THEN 'evening'
        ELSE 'after_evening_close' END"""


def diagnose_file(con, root: Path, row: dict, reasons: list[str]) -> dict:
    """Return small action/flag/time-phase aggregates from one physical MBO file."""
    day = date.fromisoformat(row["partition_date"])
    path = partition_path("mbo", row["contract"], day, root)
    if path.relative_to(root).as_posix() != row["path"]:
        raise ValueError(f"Audit path disagrees with canonical path: {row['path']}")
    if not path.is_file():
        raise FileNotFoundError(path)
    utc = utc_day_bounds(day)
    phase = _phase_sql(row["product"], day)
    # Grouping cardinality is bounded by the action enum, three flags and phases.
    # All clock comparisons use integers; no global sort or event materialization.
    sql = f"""
        SELECT action, ({phase}) AS phase,
               (CAST(flags AS INTEGER) & {int(Flags.F_SNAPSHOT)}) != 0 AS snapshot,
               (CAST(flags AS INTEGER) & {int(Flags.F_BAD_TS_RECV)}) != 0 AS bad_recv,
               (CAST(flags AS INTEGER) & {int(Flags.F_MAYBE_BAD_BOOK)}) != 0 AS maybe_bad_book,
               ts_event < {utc.start_ns} AS event_before_utc_day,
               COUNT(*) AS n_rows,
               MIN(ts_event) AS min_event_ns, MAX(ts_event) AS max_event_ns,
               MIN(ts_recv) AS min_recv_ns, MAX(ts_recv) AS max_recv_ns
        FROM read_parquet(?, hive_partitioning=false)
        GROUP BY ALL
        ORDER BY phase, action, snapshot, bad_recv, maybe_bad_book, event_before_utc_day
    """
    result = con.execute(sql, [str(path)])
    names = [c[0] for c in result.description]
    groups = [dict(zip(names, values)) for values in result.fetchall()]
    observed = sum(g["n_rows"] for g in groups)
    return {
        "product": row["product"], "contract": row["contract"], "partition_date": day.isoformat(),
        "path": row["path"], "sample_reasons": reasons, "expected_rows": row["n_rows"],
        "observed_rows": observed, "row_count_matches_audit": observed == row["n_rows"],
        "groups": groups,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=DATA_ROOT)
    parser.add_argument("--audit-parquet", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = args.data_root.resolve()
    output = args.output.resolve()
    if output.exists() or any(output.is_relative_to(root / layer) for layer in ("normalized", "reconstructed")):
        parser.error("Choose a new report path outside active dataset layers")
    rows = pq.read_table(args.audit_parquet).to_pylist()
    samples = select_samples(rows)
    if not samples:
        parser.error("No eligible sample files in audit report")
    print(f"Selected {len(samples)} MBO samples; projected columns only.", flush=True)
    results = []
    with duckdb.connect(config={"memory_limit": "2GB", "threads": 2}) as con:
        for index, (row, reasons) in enumerate(samples, 1):
            print(f"[{index}/{len(samples)}] {row['contract']} {row['partition_date']} {reasons}", flush=True)
            results.append(diagnose_file(con, root, row, reasons))
    # Missing samples must remain visible; absence of a sample is not zero trades.
    report = {
        "audit_version": "r0.4.c.1-targeted-v2",
        "scope": "deterministic diagnostic sample; no complete calendar or duplicate qualification",
        "hkex_phase_note": "Nominal local time bins, not verified market status. Feb 16 morning extends to 12:30.",
        "expected_hkex_product_dates": [[p, d] for p in HKEX_PRODUCTS for d in HKEX_DATES],
        "missing_hkex_product_dates": [[p, d] for p in HKEX_PRODUCTS for d in HKEX_DATES
            if not any(r["product"] == p and r["partition_date"] == d for r in results)],
        "samples": results,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)
        handle.write("\n")
    print(f"Report: {output}")
    return 0 if all(r["row_count_matches_audit"] for r in results) else 2


if __name__ == "__main__":
    raise SystemExit(main())
