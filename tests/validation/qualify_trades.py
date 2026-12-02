"""Independent, read-only qualification of one published Trades Only V1 partition.

DuckDB independently aggregates both files; Arrow reconciles physical rows
without using the generator, its validation engine, or its quality counters.
Only a requested audit JSON may be written. Stop all competing data writers.
This is source-to-tape qualification, not exchange acquisition completeness.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import sys
import time

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from config import DATA_ROOT
from DestinyResearch.data.common.atomic import (
    check_partition_path, close_preserving_error, publish_staged, staged_file,
)
from DestinyResearch.data.common.lineage import (
    assert_source_unchanged, assert_source_path_unchanged, fingerprint_source,
)
from DestinyResearch.data.paths import parse_date, partition_path, product_config, product_from_contract
from ingestion.schema import NORMALIZED_MBO_SCHEMA


# Independent V1 specification. Do not import the builder's projected schema,
# extraction, validation, freshness parser or statistics implementation.
_FIELDS = (
    "ts_event", "ts_recv", "price", "size", "side", "order_id", "flags",
    "norm_flags", "sequence", "subsequence", "publisher_id", "instrument_id",
)
_TAPE_SCHEMA = pa.schema([
    pa.field("ts_event", pa.uint64(), nullable=False),
    pa.field("ts_recv", pa.uint64(), nullable=False),
    pa.field("price", pa.int64(), nullable=False),
    pa.field("size", pa.uint32(), nullable=False),
    pa.field("side", pa.dictionary(pa.int8(), pa.string()), nullable=False),
    pa.field("order_id", pa.uint64(), nullable=False),
    pa.field("flags", pa.uint8(), nullable=False),
    pa.field("norm_flags", pa.uint16(), nullable=False),
    pa.field("sequence", pa.uint32(), nullable=False),
    pa.field("subsequence", pa.uint16(), nullable=False),
    pa.field("publisher_id", pa.uint16(), nullable=False),
    pa.field("instrument_id", pa.uint32(), nullable=False),
    pa.field("source_row_index", pa.uint64(), nullable=False),
])
_KEYS = frozenset("destiny." + k for k in (
    "dataset", "schema_version", "contract_version", "source.dataset",
    "source.path", "source.sha256", "source.size_bytes", "source.mtime_ns",
    "source.row_count", "generator.version", "generator.git_commit",
    "generated_at_utc", "trade_count", "trade_volume",
))
_UINT64_MAX = (1 << 64) - 1
# Explicit bit assignments from the accepted contract, not generator counters.
_FLAGS = {
    "F_LAST": 128, "F_TOB": 64, "F_SNAPSHOT": 32, "F_MBP": 16,
    "F_BAD_TS_RECV": 8, "F_MAYBE_BAD_BOOK": 4, "F_PUBLISHER_SPECIFIC": 2,
}
_NORM_FLAGS = {
    "N_SYNTHETIC": 1, "N_REPAIRED": 2, "N_COARSE_TS": 4,
    "N_VALIDATION_ANOMALY": 8, "N_INFERRED_SIDE": 16, "N_INFERRED_SIZE": 32,
}


class QualificationError(ValueError):
    """The evidence does not establish exact V1 source-to-tape parity."""


def _require(condition, detail):
    if not condition:
        raise QualificationError(detail)


def _uint(value, name):
    _require(re.fullmatch(r"0|[1-9][0-9]{0,19}", value) is not None,
             f"Noncanonical unsigned integer: {name}")
    number = int(value)
    _require(number <= _UINT64_MAX, f"Unsigned overflow: {name}")
    return number


def _lineage(tape, source, fp, expected_commit):
    raw = tape.metadata.metadata or {}
    metadata = {k.decode("utf-8"): v.decode("utf-8")
                for k, v in raw.items() if k.startswith(b"destiny.")}
    _require(set(metadata) == _KEYS and b"ARROW:schema" in raw,
             "Unexpected lineage keys or missing Arrow schema")
    _require(metadata["destiny.dataset"] == "trades"
             and metadata["destiny.source.dataset"] == "mbo", "Invalid dataset lineage")
    for key in ("schema_version", "contract_version", "generator.version"):
        _require(metadata["destiny." + key] == "1.0.0", f"Unsupported V1 {key}")
    _require(metadata["destiny.source.path"] == fp.relative_path, "Wrong lineage source path")
    _require(metadata["destiny.source.sha256"] == fp.sha256, "Source SHA-256 mismatch")
    _require(_uint(metadata["destiny.source.size_bytes"], "source.size_bytes") == fp.stat.size_bytes,
             "Source byte size mismatch")
    _require(_uint(metadata["destiny.source.row_count"], "source.row_count") == source.metadata.num_rows,
             "Source row count mismatch")
    _require(re.fullmatch(r"-?(0|[1-9][0-9]{0,19})", metadata["destiny.source.mtime_ns"]) is not None,
             "Invalid recorded source mtime")
    commit = metadata["destiny.generator.git_commit"]
    _require(re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit) is not None,
             "Malformed generator commit")
    if expected_commit is not None:
        _require(commit == expected_commit, "Unexpected generator Git commit")
    stamp = datetime.fromisoformat(metadata["destiny.generated_at_utc"])
    _require(stamp.utcoffset() == timedelta(0), "Generation timestamp is not explicitly UTC")
    count = _uint(metadata["destiny.trade_count"], "trade_count")
    volume = _uint(metadata["destiny.trade_volume"], "trade_volume")
    _require(count == tape.metadata.num_rows and count <= source.metadata.num_rows,
             "Lineage count inconsistent with footer")
    _require(volume <= count * ((1 << 32) - 1), "Impossible recorded trade volume")
    return metadata, count, volume


def _aggregate(con, path, *, source):
    """Fixed-size scalar SQL aggregates; exact HUGEINT volume, no row sorting."""
    expressions = {"trade_count": "COUNT(*)",
                   "trade_volume": "COALESCE(SUM(CAST(size AS HUGEINT)), 0)"}

    def count(name, predicate):
        expressions[name] = f"COUNT(*) FILTER (WHERE {predicate})"

    for side, predicate in (
        ("BID", "side = 'BID'"), ("ASK", "side = 'ASK'"), ("NONE", "side = 'NONE'"),
        ("OTHER", "side NOT IN ('BID', 'ASK', 'NONE')"),
    ):
        count(f"side.{side}.count", predicate)
        expressions[f"side.{side}.volume"] = (
            f"COALESCE(SUM(CAST(size AS HUGEINT)) FILTER (WHERE {predicate}), 0)"
        )
    for column, masks, unknown in (("flags", _FLAGS, 1), ("norm_flags", _NORM_FLAGS, 65472)):
        for name, mask in masks.items():
            count(f"{column}.{name}", f"({column} & {mask}) <> 0")
        count(f"{column}.unknown_bits", f"({column} & {unknown}) <> 0")
    count("price.undefined", "price = 9223372036854775807")
    count("price.zero", "price = 0")
    count("price.negative", "price < 0")
    for column in ("size", "ts_event", "ts_recv", "order_id"):
        count(f"{column}.zero", f"{column} = 0")
    # Keep identity out of Hive inference; these are exact canonical file paths.
    sql = "SELECT " + ", ".join(expressions.values()) + " FROM read_parquet(?, hive_partitioning=false)"
    if source:
        sql += " WHERE action = 'TRADE'"
    values = con.execute(sql, [str(path)]).fetchone()
    return dict(zip(expressions, map(int, values), strict=True))


def _logical(batch, name):
    a = batch.column(batch.schema.get_field_index(name))
    return a.dictionary_decode() if pa.types.is_dictionary(a.type) else a


def _check_batch(batch, schema):
    _require(batch.schema.equals(schema, check_metadata=False), "Unexpected decoded batch schema")
    for name in schema.names:
        _require(_logical(batch, name).null_count == 0, f"Null in required field: {name}")


def _compare_rows(source, tape, *, contract, batch_size):
    """Verify every physical source ordinal and inherited value, in order.

    Drive the comparison from the MBO stream and consume tape rows in physical
    order across arbitrary row-group/batch boundaries. No global joins, sorting,
    per-event Python loops, or materialized full-partition tables.
    """
    product = product_from_contract(contract)
    identities = {"venue": product_config(product)["exchange"],
                  "product": product, "contract": contract}

    def tape_batches():
        for batch in tape.iter_batches(batch_size=batch_size, use_threads=False):
            _check_batch(batch, _TAPE_SCHEMA)
            if batch.num_rows:
                yield batch

    actual = iter(tape_batches())
    right = next(actual, None)
    cursor = offset = compared = volume = 0
    for left in source.iter_batches(batch_size=batch_size, use_threads=False):
        _check_batch(left, NORMALIZED_MBO_SCHEMA)
        if not left.num_rows:
            continue
        for name, value in identities.items():
            _require(pc.all(pc.equal(_logical(left, name), value)).as_py() is True,
                     f"Source partition identity mismatch: {name}")
        # NumPy computes expected positions from the logical action values,
        # independently of the extractor's selected-index construction.
        mask = pc.equal(_logical(left, "action"), "TRADE")
        positions = np.flatnonzero(mask.to_numpy(zero_copy_only=False)).astype(np.uint64)
        _require(offset + left.num_rows <= _UINT64_MAX, "Source ordinal overflow")
        expected_indices = pa.array(positions + np.uint64(offset), type=pa.uint64())
        selected = {name: pc.filter(_logical(left, name), mask) for name in _FIELDS}
        volume += pc.sum(pc.cast(selected["size"], pa.uint64())).as_py() or 0
        offset += left.num_rows
        i = 0
        while i < len(positions):
            _require(right is not None, f"Tape ended at row {compared}")
            n = min(len(positions) - i, right.num_rows - cursor)
            _require(n > 0, "Invalid comparison cursor")
            checks = {"source_row_index": expected_indices, **selected}
            for name, expected in checks.items():
                a = expected.slice(i, n)
                b = _logical(right, name).slice(cursor, n)
                if not a.equals(b):
                    bad = pc.indices_nonzero(pc.invert(pc.equal(a, b)))
                    j = bad[0].as_py() if len(bad) else 0
                    raise QualificationError(
                        f"Row mismatch: field={name}, tape_row={compared + j}, "
                        f"expected_source_row_index={expected_indices[i + j].as_py()}"
                    )
            i += n
            cursor += n
            compared += n
            if cursor == right.num_rows:
                right, cursor = next(actual, None), 0
    _require(right is None, f"Extra tape rows after {compared} observations")
    _require(offset == source.metadata.num_rows, "Decoded MBO count differs from footer")
    _require(compared == tape.metadata.num_rows, "Decoded tape count differs from footer")
    _require(volume <= _UINT64_MAX, "Trade volume exceeds V1 uint64")
    return dict(source_row_count=offset, trade_count=compared, trade_volume=volume)


def qualify_partition(root, contract, day, *, batch_size=100_000, expected_commit=None):
    """Return a JSON-compatible PASS/FAIL report, without writing any files."""
    if type(batch_size) is not int or not 1 <= batch_size <= 1_000_000:
        raise ValueError("batch_size must be an integer in [1, 1000000]")
    if expected_commit is not None and not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", expected_commit):
        raise ValueError("Expected a complete lowercase Git SHA")
    root = Path(root).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    day = parse_date(day)
    source_path = partition_path("mbo", contract, day, root)
    tape_path = partition_path("trades", contract, day, root)
    started = time.perf_counter()
    report = dict(qualification_version="1.0.0", status="FAIL", product=product_from_contract(contract),
                  contract=contract, partition_date=day.isoformat(),
                  source_path=source_path.relative_to(root).as_posix(),
                  tape_path=tape_path.relative_to(root).as_posix(),
                  started_at_utc=datetime.now(timezone.utc).isoformat(),
                  batch_size=batch_size, duckdb_memory_limit="512MB", duckdb_threads=1,
                  pyarrow_version=pa.__version__, duckdb_version=duckdb.__version__,
                  expected_generator_commit=expected_commit, checks={}, error=None,
                  scope="Canonical physical source-to-tape parity only; no exchange completeness claim")
    checks = report["checks"]
    try:
        for path in (source_path, tape_path):
            check_partition_path(root, path, allow_missing=False)
        with ExitStack() as stack:
            source_handle = stack.enter_context(close_preserving_error(source_path.open("rb")))
            tape_handle = stack.enter_context(close_preserving_error(tape_path.open("rb")))
            source_fp = fingerprint_source(source_path, source_handle, data_root=root)
            tape_fp = fingerprint_source(tape_path, tape_handle, data_root=root)
            report.update(source_sha256=source_fp.sha256, tape_sha256=tape_fp.sha256,
                          source_size_bytes=source_fp.stat.size_bytes,
                          tape_size_bytes=tape_fp.stat.size_bytes)
            with ExitStack() as readers:
                source = readers.enter_context(close_preserving_error(pq.ParquetFile(
                    source_handle, page_checksum_verification=True)))
                tape = readers.enter_context(close_preserving_error(pq.ParquetFile(
                    tape_handle, page_checksum_verification=True)))
                _require(source.schema_arrow.equals(NORMALIZED_MBO_SCHEMA, check_metadata=False),
                         "Canonical MBO schema mismatch")
                _require(tape.schema_arrow.equals(_TAPE_SCHEMA, check_metadata=False),
                         "Canonical Trades Only schema mismatch")
                checks["schemas"] = "PASS"
                metadata, count, volume = _lineage(tape, source, source_fp, expected_commit)
                report["lineage"] = metadata
                # A mere mtime change does not invalidate a matching SHA.
                report["source_mtime_matches"] = (
                    metadata["destiny.source.mtime_ns"] == str(source_fp.stat.mtime_ns))
                checks["lineage"] = "PASS"
                with duckdb.connect(config={"memory_limit": "512MB", "threads": 1}) as con:
                    left = _aggregate(con, source_path, source=True)
                    right = _aggregate(con, tape_path, source=False)
                    source_count = con.execute(
                        "SELECT COUNT(*) FROM read_parquet(?, hive_partitioning=false)",
                        [str(source_path)]).fetchone()[0]
                report.update(duckdb_source=left, duckdb_tape=right,
                              duckdb_source_row_count=int(source_count))
                different = [key for key in left if left[key] != right[key]]
                _require(not different, "DuckDB aggregate mismatch: " + ", ".join(different))
                _require((left["trade_count"], left["trade_volume"]) == (count, volume),
                         "DuckDB count/volume differs from footer lineage")
                _require(source_count == source.metadata.num_rows, "DuckDB source row count mismatch")
                checks["duckdb_aggregates"] = "PASS"
                exact = _compare_rows(source, tape, contract=contract, batch_size=batch_size)
                report["exact_reconciliation"] = exact
                _require(exact == dict(source_row_count=source_count, trade_count=count, trade_volume=volume),
                         "Arrow/DuckDB/lineage reconciliation mismatch")
                checks["arrow_rows"] = "PASS"
            assert_source_unchanged(source_path, source_handle, source_fp)
            assert_source_unchanged(tape_path, tape_handle, tape_fp)
        for path, fp in ((source_path, source_fp), (tape_path, tape_fp)):
            check_partition_path(root, path, allow_missing=False)
            assert_source_path_unchanged(path, fp)
        checks["snapshots_unchanged"] = "PASS"
        report["status"] = "PASS"
    except Exception as exc:
        # A failed or unresolved check is never a successful qualification.
        report["error"] = f"{type(exc).__name__}: {exc}"
    report["elapsed_seconds"] = time.perf_counter() - started
    report["ended_at_utc"] = datetime.now(timezone.utc).isoformat()
    return report


def _audit_output(root, output):
    root = Path(root).resolve(strict=True)
    path = Path(output)
    if not path.is_absolute():
        path = root / path
    relative = path.relative_to(root)
    if (".." in relative.parts or not relative.is_relative_to("audits/qualification/trades")
            or path.suffix != ".json"):
        raise ValueError("Choose a new JSON path under DATA_ROOT/audits/qualification/trades")
    check_partition_path(root, path, allow_missing=True)
    if path.exists():
        raise FileExistsError(path)
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=DATA_ROOT)
    parser.add_argument("--contract", required=True)
    parser.add_argument("--date", required=True, help="Physical partition date, YYYY-MM-DD")
    parser.add_argument("--batch-size", type=int, default=100_000)
    parser.add_argument("--expected-generator-commit", default=None)
    parser.add_argument("--output", type=Path, help="New audit JSON path (relative to DATA_ROOT or absolute)")
    args = parser.parse_args()
    root = args.data_root.resolve(strict=True)
    output = _audit_output(root, args.output) if args.output is not None else None
    report = qualify_partition(root, args.contract, args.date, batch_size=args.batch_size,
                               expected_commit=args.expected_generator_commit)
    payload = json.dumps(report, indent=2, allow_nan=False, sort_keys=True) + "\n"
    if output is not None:
        with staged_file(root, output, overwrite=False) as temporary:
            temporary.write_text(payload, encoding="utf-8")
            publish_staged(root, temporary, output, overwrite=False)
    print(payload, end="")
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
