"""Independent normative OHLCV V1 schema oracle (RD.1.C.7)."""
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.derived.schemas import (
    OHLCV_CONTRACT_VERSION, OHLCV_SCHEMA, OHLCV_SCHEMA_VERSION,
)

# Freeze order, types, decimal precision and nullability independently.
EXPECTED = pa.schema([
    ("ts_start", pa.uint64()), ("ts_end", pa.uint64()),
    ("open", pa.int64()), ("high", pa.int64()), ("low", pa.int64()),
    ("close", pa.int64()), ("volume", pa.uint64()), ("n_trades", pa.uint64()),
    ("vwap", pa.int64()), ("price_size_sum", pa.decimal128(38, 0)),
    ("buy_volume", pa.uint64()), ("sell_volume", pa.uint64()),
    ("unknown_volume", pa.uint64()), ("max_ts_recv", pa.uint64()),
    ("n_late_trades", pa.uint64()), ("late_volume", pa.uint64()),
    ("n_unreliable_ts_recv", pa.uint64()),
])
EXPECTED = pa.schema([pa.field(f.name, f.type, nullable=False) for f in EXPECTED])


def test_ohlcv_v1_schema():
    assert OHLCV_SCHEMA.equals(EXPECTED, check_metadata=True)
    assert OHLCV_SCHEMA_VERSION == "1.0.0"
    assert OHLCV_CONTRACT_VERSION == "1.0.1"


def test_empty_ohlcv_parquet(tmp_path):
    path = tmp_path / "empty.parquet"
    pq.write_table(pa.Table.from_batches([], schema=OHLCV_SCHEMA), path, compression="zstd")
    assert pq.read_schema(path).equals(EXPECTED, check_metadata=True)
    assert pq.read_metadata(path).num_rows == 0


def test_exact_numeric_parquet_roundtrip(tmp_path):
    # Exercise physical types beyond signed int64, not aggregation semantics.
    row = {name: 0 for name in EXPECTED.names}
    row.update(ts_start=2**63, ts_end=2**63 + 1_000_000_000,
               open=-2**63, high=2**63-2, low=-2**63, close=-1,
               volume=2**64-1, n_trades=2**63+1, vwap=-1,
               price_size_sum=Decimal("-99999999999999999999999999999999999999"))
    table = pa.Table.from_pylist([row], schema=OHLCV_SCHEMA)
    path = tmp_path / "exact.parquet"
    pq.write_table(table, path, compression="zstd")
    result = pq.read_table(path)
    assert result.schema.equals(EXPECTED, check_metadata=True)
    assert result.to_pylist() == [row]
