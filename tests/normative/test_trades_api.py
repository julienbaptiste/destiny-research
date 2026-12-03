"""Trades Only public API and metadata-only inventory integration tests."""
from datetime import date
import importlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.paths import partition_path
from ingestion.research_windows import research_intervals
from ingestion.schema import NORMALIZED_MBO_SCHEMA
from reconstruction.build_mbp1 import MBP1_SCHEMA


CONTRACT = "ESZ25"
DAY = date(2025, 10, 1)
NEXT = date(2025, 10, 2)
builder = importlib.import_module("DestinyResearch.data.derived.build_trades")


def _source(root, day, recv_times=(), actions=None):
    if actions is None:
        actions = ["TRADE"] * len(recv_times)
    rows = [
        dict(ts_event=ts + 10, ts_recv=ts, venue="CME", product="ES",
             contract=CONTRACT, action=action, side="NONE" if i % 2 else "BID",
             price=5_000_000_000_000 + i, size=i + 1, order_id=0,
             flags=0xFF, norm_flags=0xFFFF, sequence=i, subsequence=0,
             publisher_id=1, instrument_id=2)
        for i, (ts, action) in enumerate(zip(recv_times, actions))
    ]
    path = partition_path("mbo", CONTRACT, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA),
                   path, row_group_size=2)
    return rows, path


def _oracle(rows):
    return [{**{name: row[name] for name in TRADES_SCHEMA.names[:-1]},
             "source_row_index": i}
            for i, row in enumerate(rows) if row["action"] == "TRADE"]


@pytest.fixture
def build(monkeypatch, tmp_path):
    # Real generation with synthetic sources; Git checks have their own tests.
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.0", "a" * 40))

    def run(day):
        return builder.build_trades_partition(
            CONTRACT, day, data_root=tmp_path, batch_size=2
        )

    return run


def test_catalog_read_scan_and_lineage(tmp_path, build, capsys):
    interval, = research_intervals("ES", DAY, "us")
    rows, _ = _source(tmp_path, DAY, [interval.start_ns - 1, interval.start_ns,
                                     interval.start_ns + 1, interval.end_ns],
                      ["ADD", "TRADE", "FILL", "TRADE"])
    result = build(DAY)
    assert dr.contracts("ES", dataset="trades", data_root=tmp_path) == [CONTRACT]
    assert dr.dates("ES", dataset="trades", data_root=tmp_path) == [DAY.isoformat()]
    assert dr.dates(CONTRACT, dataset="trades", data_root=tmp_path) == [DAY.isoformat()]
    table = dr.read("trades", CONTRACT, date=DAY, data_root=tmp_path)
    assert table.schema.equals(TRADES_SCHEMA, check_metadata=True)
    assert table.to_pylist() == _oracle(rows)
    assert dr.schema("trades", CONTRACT, DAY, data_root=tmp_path).equals(
        TRADES_SCHEMA, check_metadata=False
    )
    lineage = dr.partition_lineage("trades", CONTRACT, DAY, data_root=tmp_path)
    assert len(lineage) == 14
    assert lineage["destiny.source.sha256"] == result.source_sha256
    assert lineage["destiny.trade_count"] == "2"
    assert lineage["destiny.trade_volume"] == "6"
    assert "ARROW:schema" not in lineage
    assert dr.partition_lineage("mbo", CONTRACT, DAY, data_root=tmp_path) == {}
    with dr.scan("trades", CONTRACT, date=DAY, batch_size=1, data_root=tmp_path) as reader:
        assert reader.schema.equals(TRADES_SCHEMA, check_metadata=True)
        batches = list(reader)
        assert all(batch.num_rows <= 1 for batch in batches)
        assert pa.Table.from_batches(batches, schema=reader.schema).to_pylist() == _oracle(rows)
    dr.overview(data_root=tmp_path)
    assert "trades" in capsys.readouterr().out


def test_receive_clock_window_and_projection(tmp_path, build):
    interval, = research_intervals("ES", DAY, "us")
    rows, _ = _source(tmp_path, DAY, [interval.start_ns - 1, interval.start_ns,
                                     interval.end_ns - 1, interval.end_ns])
    build(DAY)
    selected = dr.read("trades", CONTRACT, date=DAY, window="us",
                       columns=["ts_event", "price", "source_row_index"], data_root=tmp_path)
    assert selected.column_names == ["ts_event", "price", "source_row_index"]
    assert selected["source_row_index"].to_pylist() == [1, 2]
    # ts_event crosses the end boundary but ts_recv remains eligible.
    assert selected["ts_event"].to_pylist() == [rows[1]["ts_event"], rows[2]["ts_event"]]
    result = dr.read("trades", CONTRACT, start_ns=interval.start_ns,
                     end_ns=interval.start_ns + 1, columns=["price"], data_root=tmp_path)
    assert result["price"].to_pylist() == [rows[1]["price"]]


def test_multifile_lineage_never_leaks_into_table(tmp_path, build):
    rows1, _ = _source(tmp_path, DAY, [100, 101])
    rows2, _ = _source(tmp_path, NEXT, [102])
    a, b = build(DAY), build(NEXT)
    assert a.source_sha256 != b.source_sha256
    table = dr.read("trades", CONTRACT, start=DAY, end=NEXT, data_root=tmp_path)
    assert table.schema.equals(TRADES_SCHEMA, check_metadata=True)
    # No guarantee of global ordering across partitions; row indices reset.
    assert sorted(table.to_pylist(), key=lambda r: r["ts_recv"]) == _oracle(rows1) + _oracle(rows2)
    for day, expected in ((DAY, a), (NEXT, b)):
        assert dr.partition_lineage("trades", CONTRACT, day, data_root=tmp_path)[
            "destiny.source.sha256"] == expected.source_sha256
    with dr.scan("trades", CONTRACT, start_ns=100, end_ns=103,
                 columns=["source_row_index"], data_root=tmp_path) as reader:
        assert not reader.schema.metadata
        assert sorted(reader.read_all()["source_row_index"].to_pylist()) == [0, 0, 1]


@pytest.mark.parametrize("population", ["empty", "no_trades"])
def test_empty_tape_is_discoverable(tmp_path, build, population):
    _source(tmp_path, DAY, [] if population == "empty" else [100],
            [] if population == "empty" else ["CLEAR"])
    build(DAY)
    assert dr.dates(CONTRACT, dataset="trades", data_root=tmp_path) == [DAY.isoformat()]
    table = dr.read("trades", CONTRACT, date=DAY, data_root=tmp_path)
    assert table.num_rows == 0
    assert table.schema.equals(TRADES_SCHEMA, check_metadata=True)
    assert dr.partition_lineage("trades", CONTRACT, DAY, data_root=tmp_path)[
        "destiny.trade_count"] == "0"


def test_missing_partition_and_no_implicit_generation(tmp_path):
    _source(tmp_path, DAY, [100])
    assert dr.contracts("ES", dataset="trades", data_root=tmp_path) == []
    with pytest.raises(FileNotFoundError):
        dr.read("trades", CONTRACT, date=DAY, data_root=tmp_path)
    with pytest.raises(FileNotFoundError):
        dr.partition_lineage("trades", CONTRACT, DAY, data_root=tmp_path)
    assert not (tmp_path / "derived").exists()


@pytest.mark.parametrize("scope", ["single", "multiple"])
def test_wrong_tape_schema_rejected_even_for_single_file(tmp_path, build, scope):
    _source(tmp_path, DAY, [100])
    build(DAY)
    wrong = partition_path("trades", CONTRACT, NEXT, tmp_path)
    pq.write_table(pa.table({"price": [1]}), wrong)
    kwargs = {"date": NEXT} if scope == "single" else {"start": DAY, "end": NEXT}
    with pytest.raises(ValueError, match="Trades Only Arrow schema"):
        dr.read("trades", CONTRACT, data_root=tmp_path, **kwargs)


def test_inventory_coverage_and_parity_metadata_only(tmp_path, build, monkeypatch):
    _source(tmp_path, DAY, [100])
    build(DAY)
    _source(tmp_path, NEXT, [])
    # A bad tape for another source, and an orphan but valid empty-schema tape.
    third = date(2025, 10, 3)
    fourth = date(2025, 10, 4)
    _source(tmp_path, third, [102])
    bad = partition_path("trades", CONTRACT, third, tmp_path)
    bad.write_bytes(b"not parquet")
    orphan = partition_path("trades", CONTRACT, fourth, tmp_path)
    pq.write_table(pa.Table.from_batches([], schema=TRADES_SCHEMA), orphan)
    mbp1 = partition_path("mbp1", CONTRACT, DAY, tmp_path)
    mbp1.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_batches([], schema=MBP1_SCHEMA), mbp1)
    other = tmp_path / "derived" / "ohlcv" / "ignored.parquet"
    other.parent.mkdir(parents=True)
    other.write_bytes(b"unregistered data")
    stage = bad.with_name(".staged.tmp")
    stage.write_bytes(b"partial")
    before = {p: p.stat().st_size for p in tmp_path.rglob("*") if p.is_file()}

    def forbidden(*args, **kwargs):
        raise AssertionError("event column reads forbidden in inventory")

    for name in ("iter_batches", "read", "read_row_group"):
        monkeypatch.setattr(pq.ParquetFile, name, forbidden)
    monkeypatch.setattr(pq, "read_table", forbidden)
    result = dr.inventory(data_root=tmp_path)
    pairs = {r["partition_date"]: r for r in result.trades_parity.to_pylist()}
    assert pairs[DAY.isoformat()]["status"] == "paired"
    assert pairs[NEXT.isoformat()]["status"] == "mbo_only"
    assert pairs[third.isoformat()]["status"] == "invalid_peer"
    assert pairs[fourth.isoformat()]["status"] == "trades_only"
    assert pairs[fourth.isoformat()]["trades_status"] == "empty"
    original = {r["partition_date"]: r["status"] for r in result.parity.to_pylist()}
    assert original == {DAY.isoformat(): "paired", NEXT.isoformat(): "mbo_only",
                        third.isoformat(): "mbo_only"}
    tape = next(r for r in result.coverage.to_pylist()
                if r["dataset"] == "trades" and r["product"] == "ES")
    assert (tape["partitions"], tape["valid_footers"], tape["empty_partitions"],
            tape["invalid_partitions"]) == (3, 2, 1, 1)
    derived = next(r for r in result.layers.to_pylist() if r["layer"] == "derived")
    assert derived["files"] == 5
    assert derived["bytes"] == sum(n for p, n in before.items()
                                   if p.is_relative_to(tmp_path / "derived"))
    # OHLCV is now registered; malformed paths are reported, never paired with MBO.
    invalid = [r for r in result.partitions.to_pylist() if r["dataset"] == "ohlcv"]
    assert len(invalid) == 1 and invalid[0]["status"] == "invalid_path"
    assert {p: p.stat().st_size for p in tmp_path.rglob("*") if p.is_file()} == before
