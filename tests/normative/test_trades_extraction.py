"""Independent streaming extraction tests; no historical data required."""
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.derived.build_trades import (
    _extract_trade_batches, iter_trade_batches,
)
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from ingestion.schema import NORMALIZED_MBO_SCHEMA


def _rows(contract="HSIG26", venue="HKEX", product="HSI"):
    # Deliberately nonmonotone clocks, sequence resets, duplicate prints,
    # non-TRADE-only groups and a standalone flagged print.
    actions = ["ADD", "CLEAR", "TRADE", "FILL", "CANCEL", "MODIFY",
               "TRADE", "FILL", "TRADE", "CANCEL", "ADD", "TRADE"]
    rows = []
    for i, action in enumerate(actions):
        rows.append(dict(
            ts_event=10 - i if i < 10 else 1, ts_recv=20 - i,
            venue=venue, product=product, contract=contract, action=action,
            side="NONE" if i == 6 else "BID" if i % 2 == 0 else "ASK",
            price=-(i + 1), size=i, order_id=0 if i == 6 else i,
            flags=0xFF if i == 6 else 0x80 if i == 4 else 0,
            norm_flags=0xFFFF if i == 6 else 0,
            sequence=7 if i < 6 else 1, subsequence=i % 3,
            publisher_id=65535, instrument_id=4294967295,
        ))
    rows[6].update(price=9223372036854775807, size=4294967295)
    rows[8] = dict(rows[2])  # Same observation, different physical row.
    rows[11].update(price=0, size=0, order_id=18446744073709551615)
    return rows


def _expected(rows):
    # Independent row-based oracle, intentionally only for tiny test fixtures.
    fields = ("ts_event", "ts_recv", "price", "size", "side", "order_id",
              "flags", "norm_flags", "sequence", "subsequence", "publisher_id",
              "instrument_id")
    return [dict({name: row[name] for name in fields}, source_row_index=i)
            for i, row in enumerate(rows) if row["action"] == "TRADE"]


def _write(path: Path, rows, row_group_size=3):
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA),
                   path, row_group_size=row_group_size, compression="zstd")


def _collect(path, batch_size, contract="HSIG26"):
    with pq.ParquetFile(path) as parquet:
        batches = list(iter_trade_batches(parquet, contract=contract, batch_size=batch_size))
    assert all(b.schema.equals(TRADES_SCHEMA, check_metadata=True) for b in batches)
    assert all(b.num_rows > 0 for b in batches)
    return pa.Table.from_batches(batches, schema=TRADES_SCHEMA).to_pylist()


@pytest.mark.parametrize("batch_size", [1, 2, 4, 5, 100_000])
@pytest.mark.parametrize("row_group_size", [1, 3, 5, 12])
def test_exact_projection_across_batches_and_row_groups(tmp_path, batch_size, row_group_size):
    rows = _rows()
    path = tmp_path / "source.parquet"
    _write(path, rows, row_group_size)
    assert _collect(path, batch_size) == _expected(rows)
    assert [r["source_row_index"] for r in _expected(rows)] == [2, 6, 8, 11]


@pytest.mark.parametrize("population", ["empty", "no_trades", "all_trades"])
def test_empty_and_homogeneous_inputs(tmp_path, population):
    rows = [] if population == "empty" else _rows()
    for row in rows:
        row["action"] = "CLEAR" if population == "no_trades" else "TRADE"
    path = tmp_path / "source.parquet"
    _write(path, rows)
    assert _collect(path, 2) == _expected(rows)


def test_databento_spread_and_partition_identity(tmp_path):
    contract = "NIY_CAL_M25U25"
    rows = _rows(contract=contract, venue="CME", product="NIY")
    path = tmp_path / "source.parquet"
    _write(path, rows)
    assert _collect(path, 4, contract=contract) == _expected(rows)


@pytest.mark.parametrize("field,bad", [("venue", "CME"), ("product", "HHI"),
                                        ("contract", "HSIH26")])
def test_identity_mismatch_on_unselected_row(tmp_path, field, bad):
    rows = _rows()
    rows[0][field] = bad  # ADD, not TRADE.
    path = tmp_path / "source.parquet"
    _write(path, rows)
    with pytest.raises(ValueError, match="identity mismatch"):
        _collect(path, 2)


@pytest.mark.parametrize("field", ["ts_recv", "price", "action", "side", "contract"])
def test_required_null_on_unselected_row(field):
    rows = _rows()
    rows[0][field] = None
    # Arrow can represent malformed batches even with non-nullable fields.
    batch = pa.RecordBatch.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA)
    with pytest.raises(ValueError, match="Null in required MBO field"):
        list(_extract_trade_batches([batch], contract="HSIG26",
                                    source_row_count=len(rows)))


def test_dictionary_logical_null():
    batch = pa.RecordBatch.from_pylist(_rows(), schema=NORMALIZED_MBO_SCHEMA)
    i = batch.schema.get_field_index("side")
    # Index 0 is valid, but the referenced dictionary value is null.
    bad = pa.DictionaryArray.from_arrays(
        pa.array([0] * batch.num_rows, type=pa.int8()),
        pa.array([None], type=pa.string()),
    )
    arrays = list(batch.columns)
    arrays[i] = bad
    malformed = pa.RecordBatch.from_arrays(arrays, schema=NORMALIZED_MBO_SCHEMA)
    with pytest.raises(ValueError, match="[Nn]ull in required MBO field"):
        list(_extract_trade_batches([malformed], contract="HSIG26",
                                    source_row_count=batch.num_rows))


def test_schema_drift(tmp_path):
    path = tmp_path / "bad.parquet"
    pq.write_table(pa.table({"action": ["TRADE"]}), path)
    with pytest.raises(ValueError, match="source schema"):
        _collect(path, 2)


@pytest.mark.parametrize("declared", [11, 13])
def test_source_count_mismatch(declared):
    batch = pa.RecordBatch.from_pylist(_rows(), schema=NORMALIZED_MBO_SCHEMA)
    with pytest.raises(ValueError, match="MBO rows|MBO row count"):
        list(_extract_trade_batches([batch], contract="HSIG26",
                                    source_row_count=declared))


def test_empty_batch_and_dictionary_order_independence():
    rows = _rows()
    # Independent dictionary encodings per batch. Indices must refer to the
    # source row position, never a dictionary code or selected-row ordinal.
    batches = [
        pa.RecordBatch.from_pylist(rows[:3], schema=NORMALIZED_MBO_SCHEMA),
        pa.RecordBatch.from_pylist([], schema=NORMALIZED_MBO_SCHEMA),
        pa.RecordBatch.from_pylist(rows[3:7], schema=NORMALIZED_MBO_SCHEMA),
        pa.RecordBatch.from_pylist(rows[7:], schema=NORMALIZED_MBO_SCHEMA),
    ]
    got = list(_extract_trade_batches(batches, contract="HSIG26", source_row_count=len(rows)))
    assert pa.Table.from_batches(got, schema=TRADES_SCHEMA).to_pylist() == _expected(rows)


def test_invalid_batch_size(tmp_path):
    path = tmp_path / "source.parquet"
    _write(path, _rows())
    with pq.ParquetFile(path) as parquet:
        with pytest.raises(ValueError, match="batch_size"):
            list(iter_trade_batches(parquet, contract="HSIG26", batch_size=0))
