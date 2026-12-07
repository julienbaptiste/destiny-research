"""Independent Trades Only V1 physical contract and layout tests."""
from datetime import date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.derived.build_trades import build_trades_partition
from DestinyResearch.data.derived.schemas import (
    TRADE_SOURCE_FIELDS, TRADES_CONTRACT_VERSION, TRADES_SCHEMA, TRADES_SCHEMA_VERSION,
)
from DestinyResearch.data.paths import partition_path, trades_partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


# Independent oracle: deliberately do not derive expected types from MBO.
EXPECTED = pa.schema([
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


def test_trades_v1_schema():
    assert TRADES_SCHEMA.equals(EXPECTED, check_metadata=True)
    assert TRADES_SCHEMA_VERSION == TRADES_CONTRACT_VERSION == "1.0.0"
    assert TRADE_SOURCE_FIELDS == tuple(EXPECTED.names[:-1])
    for name in TRADE_SOURCE_FIELDS:
        assert TRADES_SCHEMA.field(name).equals(NORMALIZED_MBO_SCHEMA.field(name))


def test_empty_parquet_preserves_physical_schema(tmp_path):
    path = tmp_path / "empty.parquet"
    pq.write_table(pa.Table.from_batches([], schema=TRADES_SCHEMA), path, compression="zstd")
    assert pq.read_schema(path).equals(EXPECTED, check_metadata=False)
    assert pq.read_metadata(path).num_rows == 0


@pytest.mark.parametrize("contract,day,identity,label", [
    ("NIYU25", "2025-06-16", "provider=databento/venue=CME/product=NIY", "20250616"),
    ("HSIG26", date(2026, 2, 2), "provider=HKEX/venue=HKEX/product=HSI", "20260202"),
    ("FESX_CAL_M25U25", "20250530", "provider=databento/venue=EUREX/product=FESX", "20250530"),
])
def test_destination_layout(tmp_path, contract, day, identity, label):
    tail = Path(identity) / f"contract={contract}" / f"year={label[:4]}" / f"month={label[4:6]}"
    source = partition_path("mbo", contract, day, tmp_path)
    destination = trades_partition_path(contract, day, tmp_path)
    assert source == tmp_path / "normalized" / tail / f"{contract}_{label}_mbo.parquet"
    assert destination == tmp_path / "derived" / "trades" / tail / f"{contract}_{label}_trades.parquet"
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("contract,day,error", [
    ("NIY", "20250616", ValueError),
    ("../NIYU25", "20250616", ValueError),
    ("NIYU25", "2025-02-30", ValueError),
    ("NIYU25", datetime(2025, 6, 16), TypeError),
])
def test_invalid_partition_identity(tmp_path, contract, day, error):
    with pytest.raises(error):
        trades_partition_path(contract, day, tmp_path)


def test_public_registry_uses_same_reserved_layout(tmp_path):
    assert set(dr.datasets()) == {"mbo", "mbp1", "trades", "ohlcv", "mbpn"}
    assert partition_path("trades", "NIYU25", "20250616", tmp_path) == (
        trades_partition_path("NIYU25", "20250616", tmp_path)
    )


def test_missing_source_preserves_destination(tmp_path):
    # Missing source blocks publication even if overwrite was requested.
    path = trades_partition_path("NIYU25", "20250616", tmp_path)
    path.parent.mkdir(parents=True)
    path.write_bytes(b"existing destination")
    before = sorted(tmp_path.rglob("*"))
    with pytest.raises(FileNotFoundError):
        build_trades_partition("NIYU25", "20250616", data_root=tmp_path, overwrite=True)
    assert path.read_bytes() == b"existing destination"
    assert sorted(tmp_path.rglob("*")) == before


@pytest.mark.parametrize("kwargs,error", [
    ({"batch_size": 0}, ValueError),
    ({"batch_size": True}, ValueError),
    ({"compression": ""}, ValueError),
    ({"overwrite": 1}, TypeError),
])
def test_generator_argument_validation(tmp_path, kwargs, error):
    with pytest.raises(error):
        build_trades_partition("NIYU25", "20250616", data_root=tmp_path, **kwargs)
    assert not list(tmp_path.iterdir())
