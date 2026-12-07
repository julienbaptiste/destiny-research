"""Synthetic public API contracts, independent of the historical data disk."""
from datetime import date
import builtins

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.paths import partition_path
from ingestion.market_config import MARKET_CONFIG
from ingestion.research_windows import research_intervals
from ingestion.schema import NORMALIZED_MBO_SCHEMA


def _write_mbo(root, contract, day, points, actions=None):
    """Write a small canonical Parquet fixture in the physical dataset layout."""
    product = contract[:-3]
    cfg = MARKET_CONFIG[product]
    rows = [
        dict(ts_event=ts, ts_recv=ts, venue=cfg["exchange"], product=product,
             contract=contract, action=action, side="BID", price=5_000_000_000_000,
             size=2, order_id=0 if action == "TRADE" else i + 1,
             flags=128, norm_flags=0, sequence=i, subsequence=0,
             publisher_id=1, instrument_id=1)
        for i, (ts, action) in enumerate(zip(points, actions or ["TRADE"] * len(points)))
    ]
    table = pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA)
    path = partition_path("mbo", contract, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, row_group_size=2)
    return table, path


@pytest.fixture
def es(tmp_path):
    day = date(2025, 10, 1)
    interval, = research_intervals("ES", day, "us")
    points = [interval.start_ns - 1, interval.start_ns, interval.start_ns + 1,
              interval.end_ns - 1, interval.end_ns]
    table, path = _write_mbo(tmp_path, "ESZ25", day, points,
                             ["ADD", "TRADE", "FILL", "TRADE", "CANCEL"])
    return tmp_path, day, interval, table, path


def test_catalog_and_facade(es, capsys):
    root, day, _, _, _ = es
    assert set(dr.datasets()) == {"mbo", "mbp1", "trades", "ohlcv", "mbpn"}
    assert dr.products() == sorted(MARKET_CONFIG)
    assert dr.windows("NIY") == ["asia", "us"]
    assert dr.contracts("ES", date=day, data_root=root) == ["ESZ25"]
    assert dr.dates("ESZ25", data_root=root) == [day.isoformat()]
    assert dr.dates("ES", data_root=root) == [day.isoformat()]
    assert dr.dates("ESZ25", dataset="mbp1", data_root=root) == []
    assert dr.schema("mbo", "ESZ25", day, data_root=root).equals(NORMALIZED_MBO_SCHEMA)
    assert dr.schema("mbo", data_root=root).equals(NORMALIZED_MBO_SCHEMA)
    assert not hasattr(dr, "get_mbo_front_rth")
    assert not hasattr(dr, "duckdb")
    dr.help()
    assert "scan(" in capsys.readouterr().out
    builtins.help(dr.read)
    assert "physical" in capsys.readouterr().out


def test_read_projection_window_and_streaming(es):
    root, day, interval, expected, _ = es
    table = dr.read("mbo", "ESZ25", date=day, data_root=root)
    assert table.schema.equals(expected.schema)
    # Parquet row groups may use different dictionary encodings for equal values.
    assert table.to_pylist() == expected.to_pylist()
    # The timestamp filter works even when ts_recv is not projected.
    args = dict(date=day, window="us", columns=["action", "price"],
                batch_size=2, data_root=root)
    result = dr.read("mbo", "ESZ25", **args)
    assert result.column_names == ["action", "price"]
    assert result["action"].to_pylist() == ["TRADE", "FILL", "TRADE"]
    assert result.schema.field("action").type == NORMALIZED_MBO_SCHEMA.field("action").type
    with dr.scan("mbo", "ESZ25", **args) as reader:
        assert isinstance(reader, pa.RecordBatchReader)
        batches = list(reader)
        assert all(batch.num_rows <= 2 for batch in batches)
        assert pa.Table.from_batches(batches, schema=reader.schema).equals(result)
    selected = dr.filter_window(table, "ES", day, "us")
    assert selected["ts_recv"].to_pylist() == [
        interval.start_ns, interval.start_ns + 1, interval.end_ns - 1]


def test_absolute_time_and_physical_date_are_distinct(es):
    root, day, interval, _, _ = es
    # Deliberately put an event in an adjacent physical file with a timestamp
    # in the requested UTC window: absolute reads must inspect both files.
    _write_mbo(root, "ESZ25", date(2025, 10, 2), [interval.start_ns + 2])
    args = dict(start_ns=interval.start_ns, end_ns=interval.start_ns + 3,
                columns=["ts_recv"], data_root=root)
    absolute = dr.read("mbo", "ESZ25", **args)
    assert sorted(absolute["ts_recv"].to_pylist()) == [
        interval.start_ns, interval.start_ns + 1, interval.start_ns + 2]
    single = dr.read("mbo", "ESZ25", date=day, **args)
    assert single.num_rows == 2
    partition_range = dr.read("mbo", "ESZ25", start="20251001", end="2025-10-03",
                              columns=["ts_recv"], data_root=root)
    assert partition_range.num_rows == 6


def test_hkex_lunch_and_statistics(tmp_path):
    day = date(2026, 2, 3)
    am, pm = research_intervals("HSI", day, "day")
    points = [am.start_ns - 1, am.start_ns, am.end_ns - 1, am.end_ns,
              pm.start_ns - 1, pm.start_ns, pm.end_ns - 1, pm.end_ns]
    table, _ = _write_mbo(tmp_path, "HSIG26", day, points)
    selected = dr.read("mbo", "HSIG26", date=day, window="day", data_root=tmp_path)
    assert selected["ts_recv"].to_pylist() == [am.start_ns, am.end_ns - 1, pm.start_ns, pm.end_ns - 1]
    assert dr.filter_window(table, "HSI", day, "day").equals(selected)
    stats = dr.get_contract_stats("HSIG26", day, window="day", data_root=tmp_path)
    assert stats["n_rows"] == stats["n_trade"] == 4
    assert stats["price_min_pts"] == 5000
    assert dr.get_product_stats("HSIG26", day, day, window="day", data_root=tmp_path)["n_trade"].to_pylist() == [4]
    assert dr.get_cross_market_summary(["HSIG26"], day, data_root=tmp_path)["n_trade"].to_pylist() == [8]
    empty = dr.get_product_stats("HSIG26", "2026-02-04", "2026-02-04", data_root=tmp_path)
    assert empty.num_rows == 0
    assert empty["n_trade"].type == pa.int64()
    assert empty["fill_rate"].type == pa.float64()


def test_mbp1_registry_and_real_price_passthrough(es):
    root, day, interval, _, _ = es
    table = pa.table({"ts_recv": pa.array([interval.start_ns], type=pa.uint64()),
                      "bid_px_00": pa.array([5000.25], type=pa.float64()),
                      "ask_px_00": pa.array([5000.50], type=pa.float64())})
    path = partition_path("mbp1", "ESZ25", day, root)
    path.parent.mkdir(parents=True)
    pq.write_table(table, path)
    assert dr.contracts("ES", dataset="mbp1", data_root=root) == ["ESZ25"]
    assert dr.read("mbp1", "ESZ25", date=day, window="us", data_root=root).equals(table)
    assert dr.schema("mbp1", data_root=root).equals(table.schema)


def test_datetime_exact_nanoseconds(es):
    _, _, interval, table, _ = es
    shown = dr.with_datetime(table)
    assert shown["ts_recv_dt"].type == pa.timestamp("ns", tz="UTC")
    assert shown["ts_recv_dt"].cast(pa.int64()).to_pylist() == table["ts_recv"].to_pylist()
    assert shown["ts_recv_dt"][2].value == interval.start_ns + 1
    with pytest.raises(ValueError):
        dr.with_datetime(shown)
    with pytest.raises(pa.ArrowInvalid):
        dr.with_datetime(pa.table({"ts_recv": pa.array([2**64 - 1], type=pa.uint64())}))


@pytest.mark.parametrize("kwargs", [
    {}, {"start": "2025-10-01"}, {"start_ns": 10},
    {"date": "2025-10-01", "start": "2025-10-01", "end": "2025-10-02"},
    {"date": "2025-10-01", "window": "asia"},
    {"date": "2025-10-01", "columns": ["missing"]},
    {"date": "2025-10-01", "columns": ["price", "price"]},
    {"date": "2025-10-01", "batch_size": 0},
    {"start": "2025-10-02", "end": "2025-10-01"},
])
def test_invalid_scope_fails_explicitly(es, kwargs):
    root, _, _, _, _ = es
    with pytest.raises(ValueError):
        dr.read("mbo", "ESZ25", data_root=root, **kwargs)


def test_missing_file_and_schema_drift(es):
    root, day, interval, _, _ = es
    with pytest.raises(FileNotFoundError):
        dr.read("mbo", "ESZ25", date="2025-10-02", data_root=root)
    with pytest.raises(FileNotFoundError):
        dr.read("trades", "ESZ25", date=day, data_root=root)
    with pytest.raises(ValueError):
        dr.read("unknown", "ESZ25", date=day, data_root=root)
    with pytest.raises(ValueError):
        dr.read("mbo", "ES", date=day, data_root=root)
    path = partition_path("mbo", "ESZ25", "2025-10-02", root)
    pq.write_table(pa.table({"ts_recv": [interval.start_ns]}), path)
    with pytest.raises(ValueError, match="Inconsistent Arrow schema"):
        dr.read("mbo", "ESZ25", start=day, end="2025-10-02", data_root=root)


def test_front_selection_requires_prior_history(es):
    root, day, _, _, _ = es
    with pytest.raises(ValueError, match="unavailable"):
        dr.get_front_contract("ES", day, data_root=root)
    with pytest.raises(ValueError, match="metric"):
        dr.get_front_contract("ES", day, metric="unknown", data_root=root)
