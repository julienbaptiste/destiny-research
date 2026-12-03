"""Reproducible, bounded-memory OHLCV core benchmark on synthetic tapes.

Run one interval per fresh Python process to measure process-level peak RSS.
All files are generated in a unique temporary directory and removed on exit.
No production DATA_ROOT access, no implicit generation on import, no MBO
qualification claim. Timings exclude creation of the synthetic input tapes.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import json
from pathlib import Path
import sys
import tempfile
import time

# Support direct execution from the repository root.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.derived.build_ohlcv import build_ohlcv_partition
from DestinyResearch.data.derived.intervals import parse_interval
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.paths import partition_path


DAY = "2025-10-01"
NEXT = "2025-10-02"
CONTRACT = "ESZ25"
DAY_NS = 86_400_000_000_000
D = (date(2025, 10, 1) - date(1970, 1, 1)).days * DAY_NS
RSS_TARGET = 2 * 1024**3


def _write_tape(root: Path, day: str, rows: int, batch_size: int, seed: int) -> None:
    rng = np.random.default_rng(seed)
    path = partition_path("trades", CONTRACT, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    total_volume = 0
    with pq.ParquetWriter(path, TRADES_SCHEMA, compression="zstd",
                          write_page_checksum=True) as writer:
        for offset in range(0, rows, batch_size):
            n = min(batch_size, rows-offset)
            # Broad event-time coverage, nonmonotone ordering, signed prices,
            # all three aggressor sides, delayed and flagged receive clocks.
            event = rng.integers(D, D+DAY_NS, size=n, dtype=np.uint64)
            recv = event + rng.integers(0, 2_000_000_000, size=n, dtype=np.uint64)
            prices = rng.integers(-10000, 10001, size=n, dtype=np.int64)*1_000_000_000
            sizes = rng.integers(1, 101, size=n, dtype=np.uint32)
            flags = np.zeros(n, dtype=np.uint8)
            flags[::127] = 8
            flags[::251] = 32
            total_volume += int(sizes.sum(dtype=np.uint64))
            sides = pa.DictionaryArray.from_arrays(
                pa.array(rng.integers(0, 3, size=n, dtype=np.int8)),
                pa.array(["BID", "ASK", "NONE"]))
            arrays = {
                "ts_event": pa.array(event), "ts_recv": pa.array(recv),
                "price": pa.array(prices), "size": pa.array(sizes), "side": sides,
                "order_id": pa.array(np.zeros(n, dtype=np.uint64)),
                "flags": pa.array(flags),
                "norm_flags": pa.array(np.zeros(n, dtype=np.uint16)),
                "sequence": pa.array(np.zeros(n, dtype=np.uint32)),
                "subsequence": pa.array(np.zeros(n, dtype=np.uint16)),
                "publisher_id": pa.array(np.ones(n, dtype=np.uint16)),
                "instrument_id": pa.array(np.ones(n, dtype=np.uint32)),
                "source_row_index": pa.array(np.arange(offset, offset+n, dtype=np.uint64)),
            }
            writer.write_batch(pa.RecordBatch.from_arrays(
                [arrays[name] for name in TRADES_SCHEMA.names], schema=TRADES_SCHEMA))
        # Deliberately synthetic immediate-source fixture: no MBO file exists.
        writer.add_key_value_metadata({
            "destiny.dataset": "trades", "destiny.schema_version": "1.0.0",
            "destiny.contract_version": "1.0.0", "destiny.source.dataset": "mbo",
            "destiny.source.path": partition_path("mbo", CONTRACT, day, root).relative_to(root).as_posix(),
            "destiny.source.sha256": "0"*64, "destiny.source.size_bytes": "1",
            "destiny.source.mtime_ns": "0", "destiny.source.row_count": str(rows),
            "destiny.generator.version": "1.0.0", "destiny.generator.git_commit": "0"*40,
            "destiny.generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "destiny.trade_count": str(rows), "destiny.trade_volume": str(total_volume),
        })


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=1_000_000, help="Total prints across two tapes")
    parser.add_argument("--batch-size", type=int, default=100_000)
    parser.add_argument("--interval", default="1s")
    parser.add_argument("--seed", type=int, default=20261203)
    args = parser.parse_args()
    if not 2 <= args.rows <= 10_000_000 or not 1 <= args.batch_size <= 1_000_000 or args.seed < 0:
        parser.error("Require 2..10000000 rows, 1..1000000 batch size and nonnegative seed")
    interval = parse_interval(args.interval)
    with tempfile.TemporaryDirectory(prefix="destiny-ohlcv-benchmark-") as directory:
        root = Path(directory)
        started = time.perf_counter()
        first = args.rows // 2
        _write_tape(root, DAY, first, args.batch_size, args.seed)
        _write_tape(root, NEXT, args.rows-first, args.batch_size, args.seed+1)
        fixture_seconds = time.perf_counter()-started
        result = build_ohlcv_partition(CONTRACT, DAY, interval, source_dates=[DAY, NEXT],
                                       data_root=root, batch_size=args.batch_size)
        if result.stats.scanned.count != args.rows or result.stats.target.count != args.rows:
            raise RuntimeError("Synthetic benchmark population mismatch")
        rss = result.peak_rss_bytes
        summary = {
            "synthetic_only": True, "interval": interval.name, "seed": args.seed,
            "batch_size": args.batch_size, "scanned_prints": result.stats.scanned.count,
            "eligible_prints": result.stats.eligible.count, "excluded_prints": result.stats.excluded.count,
            "bars": result.bar_count, "input_bytes": result.input_size_bytes,
            "output_bytes": result.output_size_bytes, "fixture_seconds": fixture_seconds,
            "fingerprint_seconds": result.fingerprint_seconds,
            "aggregation_seconds": result.aggregation_seconds, "write_seconds": result.write_seconds,
            "validation_seconds": result.validation_seconds, "elapsed_seconds": result.elapsed_seconds,
            "aggregation_prints_per_second": args.rows / result.aggregation_seconds,
            "end_to_end_prints_per_second": args.rows / result.elapsed_seconds,
            "peak_rss_bytes": rss, "peak_rss_target_bytes": RSS_TARGET,
            # RSS includes input generation and imports; this is conservative,
            # and process-level rather than an isolated allocator measurement.
            "rss_target_met": None if rss is None else rss < RSS_TARGET,
            "dependency_sha256": result.dependencies_sha256,
        }
        print(json.dumps(summary, indent=2, sort_keys=True))
    return 0 if rss is not None and rss < RSS_TARGET else 1


if __name__ == "__main__":
    raise SystemExit(main())
