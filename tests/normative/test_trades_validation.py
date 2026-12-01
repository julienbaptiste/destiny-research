"""Independent validator tests for staged Trades Only files."""
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import GeneratorIdentity, fingerprint_source
from DestinyResearch.data.derived.metadata import TradeStatistics, trades_footer_metadata
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.derived.validation import TradesIntegrityError, validate_staged_trades
from ingestion.schema import NORMALIZED_MBO_SCHEMA


def _fixture(tmp_path):
    source = tmp_path / "normalized" / "fixture.parquet"
    source.parent.mkdir()
    rows = []
    for i, action in enumerate(("ADD", "TRADE", "FILL", "TRADE", "CLEAR", "TRADE", "TRADE")):
        rows.append(dict(ts_event=100 - i, ts_recv=200 - i, venue="HKEX",
                         product="HSI", contract="HSIG26", action=action,
                         side=("BID", "ASK", "NONE")[i % 3],
                         price=100 + i, size=1, order_id=i, flags=i,
                         norm_flags=i, sequence=2, subsequence=i,
                         publisher_id=1, instrument_id=2))
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA),
                   source, row_group_size=3)
    # Independent tiny-fixture oracle, not the production extractor.
    prints = [{**{f: row[f] for f in TRADES_SCHEMA.names[:-1]}, "source_row_index": i}
              for i, row in enumerate(rows) if row["action"] == "TRADE"]
    expected = pa.RecordBatch.from_pylist(prints, schema=TRADES_SCHEMA)
    stats = TradeStatistics()
    stats.update(expected)
    with source.open("rb") as fh:
        fp = fingerprint_source(source, fh, data_root=tmp_path)
    metadata = trades_footer_metadata(
        fp, source_row_count=len(rows), generator=GeneratorIdentity("1.0.0", "a" * 40),
        stats=stats, generated_at_utc=datetime(2026, 12, 1, tzinfo=timezone.utc),
    )
    return source, prints, metadata


def _write(path, prints, metadata, *, row_group_size=2):
    table = pa.Table.from_pylist(prints, schema=TRADES_SCHEMA)
    with pq.ParquetWriter(path, TRADES_SCHEMA, write_page_checksum=True) as writer:
        writer.write_table(table, row_group_size=row_group_size)
        writer.add_key_value_metadata(metadata)


def _validate(source, path, metadata, *, batch_size=2):
    with pq.ParquetFile(source) as parquet:
        return validate_staged_trades(
            parquet, path, contract="HSIG26", expected_metadata=metadata,
            expected_count=4, expected_volume=4, batch_size=batch_size,
        )


@pytest.mark.parametrize("batch_size", [1, 2, 4, 100_000])
@pytest.mark.parametrize("row_group_size", [1, 3, 4])
def test_valid_tape_different_batch_boundaries(tmp_path, batch_size, row_group_size):
    source, prints, metadata = _fixture(tmp_path)
    staged = tmp_path / "staged.tmp"
    _write(staged, prints, metadata, row_group_size=row_group_size)
    result = _validate(source, staged, metadata, batch_size=batch_size)
    assert (result.trade_count, result.trade_volume) == (4, 4)


@pytest.mark.parametrize("field,value", [
    ("ts_event", 0), ("ts_recv", 0), ("price", -1), ("side", "NONE"),
    ("order_id", 0), ("flags", 255), ("norm_flags", 65535),
    ("sequence", 99), ("subsequence", 99), ("publisher_id", 99),
    ("instrument_id", 99), ("source_row_index", 0),
])
def test_exact_field_divergence_despite_equal_count_and_volume(tmp_path, field, value):
    source, prints, metadata = _fixture(tmp_path)
    prints[0][field] = value
    staged = tmp_path / "staged.tmp"
    _write(staged, prints, metadata)
    with pytest.raises(TradesIntegrityError, match=f"field={field}"):
        _validate(source, staged, metadata)


@pytest.mark.parametrize("mutation", ["swap", "duplicate", "redistribute_volume", "omit"])
def test_order_exhaustivity_and_volume_distribution(tmp_path, mutation):
    source, prints, metadata = _fixture(tmp_path)
    if mutation == "swap":
        prints[0], prints[1] = prints[1], prints[0]
    elif mutation == "duplicate":
        prints[1] = prints[0].copy()
    elif mutation == "redistribute_volume":
        prints[0]["size"], prints[1]["size"] = 0, 2
    else:
        prints.pop()
    staged = tmp_path / "staged.tmp"
    _write(staged, prints, metadata)
    with pytest.raises(TradesIntegrityError):
        _validate(source, staged, metadata)


@pytest.mark.parametrize("mutation", ["wrong_sha", "missing_key", "wrong_schema", "corrupt"])
def test_staged_metadata_schema_and_readability(tmp_path, mutation):
    source, prints, metadata = _fixture(tmp_path)
    staged = tmp_path / "staged.tmp"
    bad = metadata.copy()
    if mutation == "wrong_sha":
        bad["destiny.source.sha256"] = "b" * 64
    elif mutation == "missing_key":
        del bad["destiny.generator.version"]
    if mutation == "wrong_schema":
        pq.write_table(pa.table({"price": [1, 2, 3, 4]}), staged)
    elif mutation == "corrupt":
        staged.write_bytes(b"not parquet")
    else:
        _write(staged, prints, bad)
    with pytest.raises((TradesIntegrityError, pa.ArrowInvalid, OSError)):
        _validate(source, staged, metadata)
