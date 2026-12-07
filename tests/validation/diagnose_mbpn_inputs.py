"""RD.1.E read-only MBO diagnostics before freezing the MBP-N contract.

Scan explicit contract/physical-date partitions in source order. The independent
order shadow is a diagnostic aid, not a reconstruction oracle. It retains only
active orders; after ambiguous events its results are conditional on that shadow.
JSON is emitted on stdout; no dataset or report is written by this module.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pyarrow.parquet as pq

from config import DATA_ROOT
from DestinyResearch.data.common.atomic import check_partition_path
from DestinyResearch.data.paths import partition_path, parse_date, product_from_contract, product_config
from ingestion.schema import Action, Flags, NormFlags, NORMALIZED_MBO_SCHEMA, Side, UNDEF_PRICE


# Reuse historical qualification anchors, plus the known HHI residual-risk day.
CANARIES = (
    ("ESZ25", "2025-10-01"), ("FDAXM25", "2025-05-02"),
    ("FESXM25", "2025-05-02"), ("FSMIM25", "2025-05-23"),
    ("NIYU25", "2025-06-16"), ("NKDM25", "2025-04-07"),
    ("HSIG26", "2026-02-03"), ("MHIG26", "2026-02-03"),
    ("HHIG26", "2026-02-03"), ("MCHH26", "2026-02-10"),
    ("FSMIM25", "2025-05-29"),
)
COLUMNS = ("venue", "product", "contract", "instrument_id", "publisher_id",
           "action", "side", "order_id", "price", "size", "flags", "norm_flags")
FLAG_NAMES = ("F_LAST", "F_TOB", "F_MBP", "F_SNAPSHOT", "F_MAYBE_BAD_BOOK",
              "F_BAD_TS_RECV", "F_PUBLISHER_SPECIFIC")
FINDINGS = (
    "duplicate_active_add", "cancel_zero_price", "cancel_zero_price_nonzero_order",
    "cancel_zero_price_at_zero_order", "cancel_zero_price_unknown_order",
    "cancel_nonzero_price_mismatch",
    "cancel_unknown_order", "cancel_size_overrun", "modify_unknown_order",
    "invalid_resting_side", "mixed_book_group", "mixed_snapshot_group",
    "unterminated_physical_group", "unterminated_book_groups",
    "tob_non_add_control", "validation_anomaly",
)
MAX_EXAMPLES = 5
LAST, TOB, SNAPSHOT = map(int, (Flags.F_LAST, Flags.F_TOB, Flags.F_SNAPSHOT))
ANOMALY = int(NormFlags.N_VALIDATION_ANOMALY)


def _stat_key(st):
    """Detect ordinary concurrent source replacement or mutation, not hash identity."""
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def scan_partition(root, contract, day, *, batch_size=100_000):
    """Scan one canonical file with bounded batches and active-order state."""
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    root = Path(root).resolve(strict=True)
    path = partition_path("mbo", contract, day, root)
    check_partition_path(root, path, allow_missing=False)
    product = product_from_contract(contract)
    venue = product_config(product)["exchange"]
    counts = Counter(dict.fromkeys(FINDINGS, 0))
    actions, raw_flags, raw_norm = Counter(), Counter(), Counter()
    flagged_actions = {name: Counter() for name in FLAG_NAMES}
    flags_count, norm_count = Counter(), Counter()
    books, active = Counter(), defaultdict(dict)
    group_keys, pending_books = set(), set()
    group_snapshot, group_live = False, False
    group_rows = peak_active = n_active = rows = 0
    examples = defaultdict(list)

    def finding(name, index, book, **detail):
        counts[name] += 1
        if len(examples[name]) < MAX_EXAMPLES:
            examples[name].append({"source_row_index": index, "book": list(book), **detail})

    def clear_side(orders, side):
        # Do not keep retired order IDs: memory scales with the active book.
        keys = [key for key in orders if key[1] == side]
        for key in keys:
            del orders[key]

    started = time.perf_counter()
    before = _stat_key(path.stat())
    with path.open("rb") as source:
        if _stat_key(os.fstat(source.fileno())) != before:
            raise RuntimeError("Source changed before scan")
        parquet = pq.ParquetFile(source)
        if not parquet.schema_arrow.equals(NORMALIZED_MBO_SCHEMA, check_metadata=False):
            raise ValueError("Unexpected canonical MBO schema")
        expected_rows = parquet.metadata.num_rows
        for batch in parquet.iter_batches(batch_size=batch_size, columns=list(COLUMNS)):
            # Decode dictionary values, never compare dictionary indices.
            arrays = [batch.column(batch.schema.get_field_index(c)) for c in COLUMNS]
            if any(a.null_count for a in arrays):
                raise ValueError("Null in non-nullable canonical MBO column")
            for v, p, c, iid, pid, action, side, oid, price, size, flags, norm in zip(
                    *(a.to_pylist() for a in arrays)):
                if (v, p, c) != (venue, product, contract):
                    raise ValueError(f"Partition identity mismatch at row {rows}")
                index = rows
                rows += 1
                book = (iid, pid)
                books[book] += 1
                actions[action] += 1
                # Aggregate raw combinations in the hot loop; decode bits once
                # per observed combination after scanning the partition.
                raw_flags[flags, action] += 1
                raw_norm[norm] += 1
                if norm & ANOMALY:
                    finding("validation_anomaly", index, book, action=action)

                # Track both the legacy contiguous group and per-book pending
                # boundaries. Mixed groups are evidence, not proof of corruption.
                group_keys.add(book)
                pending_books.add(book)
                group_rows += 1
                snapshot = bool(flags & SNAPSHOT)
                group_snapshot |= snapshot
                group_live |= not snapshot
                if flags & LAST:
                    counts["terminal_rows"] += 1
                    if len(group_keys) > 1:
                        finding("mixed_book_group", index, book, books=len(group_keys))
                    if group_snapshot and group_live:
                        finding("mixed_snapshot_group", index, book)
                    group_keys.clear()
                    pending_books.discard(book)
                    group_rows = 0
                    group_snapshot = group_live = False

                if action not in Action.BOOK_ACTIONS:
                    continue
                orders = active[book]
                old_count = len(orders)
                key = (oid, side)
                tob = bool(flags & TOB)
                if action == Action.CLEAR:
                    orders.clear()
                elif side not in Side.ORDER_SIDES:
                    finding("invalid_resting_side", index, book, action=action)
                elif tob and (price == UNDEF_PRICE or action == Action.ADD):
                    # Synthetic TOB replaces a side; it has no active order ID.
                    clear_side(orders, side)
                elif tob:
                    finding("tob_non_add_control", index, book, action=action)
                    # Preserve the last known shadow, rather than invent a policy.
                elif action == Action.ADD:
                    if key in orders:
                        finding("duplicate_active_add", index, book, order_id=oid,
                                side=side, previous_price=orders[key][0], price=price)
                    # Latest ADD is a diagnostic convention, not a repair policy.
                    orders[key] = (price, size)
                elif action == Action.MODIFY:
                    if key not in orders:
                        finding("modify_unknown_order", index, book, order_id=oid, side=side)
                    orders[key] = (price, size)
                elif action == Action.CANCEL:
                    if price == 0:
                        finding("cancel_zero_price", index, book, order_id=oid, side=side)
                    previous = orders.get(key)
                    if previous is None:
                        finding("cancel_unknown_order", index, book, order_id=oid, side=side)
                        if price == 0:
                            finding("cancel_zero_price_unknown_order", index, book,
                                    order_id=oid, side=side)
                    else:
                        resting_price, resting_size = previous
                        if price == 0:
                            name = ("cancel_zero_price_at_zero_order" if resting_price == 0
                                    else "cancel_zero_price_nonzero_order")
                            finding(name, index, book, order_id=oid, side=side,
                                    resting_price=resting_price, size=size)
                        elif price != resting_price:
                            finding("cancel_nonzero_price_mismatch", index, book,
                                    order_id=oid, price=price, resting_price=resting_price)
                        if size > resting_size:
                            finding("cancel_size_overrun", index, book, order_id=oid,
                                    size=size, resting_size=resting_size)
                        # Match by order identity for the diagnostic, not the
                        # legacy CANCEL price lookup. This is intentionally independent.
                        if size >= resting_size:
                            del orders[key]
                        else:
                            orders[key] = (resting_price, resting_size - size)
                n_active += len(orders) - old_count
                peak_active = max(peak_active, n_active)
        if rows != expected_rows:
            raise RuntimeError(f"Footer row count mismatch: {rows} != {expected_rows}")
        if _stat_key(os.fstat(source.fileno())) != before or _stat_key(path.stat()) != before:
            raise RuntimeError("Source changed during scan")
    for (bits, action), count in raw_flags.items():
        for name in FLAG_NAMES:
            if bits & int(getattr(Flags, name)):
                flags_count[name] += count
                flagged_actions[name][action] += count
    for bits, count in raw_norm.items():
        for flag in NormFlags:
            if bits & int(flag):
                norm_count[flag.name] += count
    if group_rows:
        counts["unterminated_physical_group"] = 1
    counts["unterminated_book_groups"] = len(pending_books)
    return {
        "contract": contract, "partition_date": parse_date(day).isoformat(),
        "path": str(path.relative_to(root)), "rows": rows, "source_size_bytes": before[2],
        "source_mtime_ns": before[3], "actions": dict(actions),
        "flags": {name: flags_count[name] for name in FLAG_NAMES},
        "flagged_actions": {name: dict(c) for name, c in flagged_actions.items()},
        "norm_flags": dict(norm_count), "findings": dict(counts),
        "books": [{"instrument_id": iid, "publisher_id": pid, "rows": n}
                  for (iid, pid), n in sorted(books.items())],
        "pending_books": [list(b) for b in sorted(pending_books)],
        "unterminated_physical_rows": group_rows,
        "peak_shadow_active_orders": peak_active, "examples": dict(examples),
        "elapsed_seconds": round(time.perf_counter() - started, 3),
    }


def diagnose(root, partitions=CANARIES, *, batch_size=100_000):
    """Return all scan results; findings are not qualification verdicts."""
    keys = [(c, parse_date(d).isoformat()) for c, d in partitions]
    if not keys or len(set(keys)) != len(keys):
        raise ValueError("Select nonempty, unique contract/date keys")
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    results, errors = [], []
    for contract, day in keys:
        try:
            results.append(scan_partition(root, contract, day, batch_size=batch_size))
        except (OSError, ValueError, RuntimeError) as exc:
            errors.append({"contract": contract, "partition_date": day,
                           "error": f"{type(exc).__name__}: {exc}"})
    total = Counter(dict.fromkeys(FINDINGS, 0))
    for result in results:
        total.update(result["findings"])
    return {
        "report_version": "rd1e.mbpn-inputs.v1",
        "status": "INCOMPLETE" if errors else "COMPLETE",
        "scope": [{"contract": c, "partition_date": d} for c, d in keys],
        "batch_size": batch_size, "partitions": results, "errors": errors,
        "summary": {"requested": len(keys), "scanned": len(results),
                    "rows": sum(r["rows"] for r in results), "findings": dict(total)},
        "limitations": [
            "Shadow is conditional on observed events and diagnostic conventions after anomalies.",
            "Mixed books and missing F_LAST are observations; provider interpretation remains open.",
            "No proof of full-depth availability, source completeness or historical L1 parity.",
            "Source stat stability is not a cryptographic fingerprint.",
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=DATA_ROOT)
    parser.add_argument("--partition", nargs=2, action="append", metavar=("CONTRACT", "DATE"),
                        help="Repeat to replace the default canary scope")
    parser.add_argument("--batch-size", type=int, default=100_000)
    args = parser.parse_args()
    try:
        report = diagnose(args.data_root, args.partition or CANARIES, batch_size=args.batch_size)
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2))
    print(f'{report["status"]}: {report["summary"]}', file=sys.stderr)
    return 0 if report["status"] == "COMPLETE" else 1


if __name__ == "__main__":
    raise SystemExit(main())
