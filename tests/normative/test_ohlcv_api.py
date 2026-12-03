"""Public OHLCV API: explicit intervals, UTC labels, and whole-bar filters."""
from datetime import date
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived import build_ohlcv as builder
from DestinyResearch.data.derived.schemas import OHLCV_SCHEMA
from DestinyResearch.data.paths import ohlcv_partition_path
from ingestion.research_windows import research_intervals
from test_ohlcv_freshness import CONTRACT, DAY, NEXT, D, N, tape


S = 1_000_000_000


@pytest.fixture(autouse=True)
def identity(monkeypatch):
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.1", "a"*40))


def generate(root, intervals=("1s", "1m", "1d")):
    plan = dr.plan_ohlcv(contracts=[CONTRACT], intervals=intervals, data_root=root)
    assert isinstance(plan, dr.OHLCVPlan)
    report = dr.execute_ohlcv_plan(plan, confirm_plan_id=plan.plan_id, progress=False)
    assert report.status == "COMPLETED"
    return report


def test_catalog_read_streaming_and_lineage(tmp_path, capsys):
    tape(tmp_path, DAY, [D+1, D+S, D+N+1])
    tape(tmp_path, NEXT, [D+2, D+N+S])
    report = generate(tmp_path)
    assert report.summary["published"] == 6
    assert dr.contracts("ES", dataset="ohlcv", interval="60s", data_root=tmp_path) == [CONTRACT]
    assert dr.dates("ES", dataset="ohlcv", interval=60, data_root=tmp_path) == [DAY, NEXT]
    assert dr.dates(CONTRACT, dataset="ohlcv", interval="90s", data_root=tmp_path) == []
    bars = dr.read("ohlcv", CONTRACT, start=DAY, end=NEXT, interval="1s", data_root=tmp_path)
    assert bars.schema.equals(OHLCV_SCHEMA, check_metadata=True)
    assert bars["ts_start"].to_pylist() == [D, D+S, D+N, D+N+S]
    assert bars["n_trades"].to_pylist() == [2, 1, 1, 1]
    with dr.scan("ohlcv", CONTRACT, date=DAY, interval="1s", columns=["volume"],
                 batch_size=1, data_root=tmp_path) as reader:
        assert reader.schema.names == ["volume"]
        batches = list(reader)
        assert all(b.num_rows <= 1 for b in batches)
        assert sum(b.column(0)[0].as_py() for b in batches if b.num_rows) == 3
    actual = dr.schema("ohlcv", interval="60s", data_root=tmp_path)
    assert actual.equals(OHLCV_SCHEMA, check_metadata=False)
    metadata = dr.partition_lineage("ohlcv", CONTRACT, DAY, interval="1m", data_root=tmp_path)
    assert metadata["destiny.interval_ns"] == str(60*S)
    assert metadata["destiny.utc_date"] == DAY
    assert len(json.loads(metadata["destiny.source.dependencies"])) == 2
    assert "destiny.source.revisions_sha256" in metadata
    dr.overview(data_root=tmp_path)
    assert "ohlcv (1m, UTC)" in capsys.readouterr().out


def test_absolute_bounds_keep_only_fully_contained_bars(tmp_path):
    tape(tmp_path, DAY, [D+1, D+60*S, D+120*S, D+180*S])
    generate(tmp_path, ("1m",))
    # First bar overlaps the lower boundary; fourth bar starts at the upper
    # boundary. The third bar ends exactly at the requested upper boundary.
    selected = dr.read("ohlcv", CONTRACT, interval="1m", start_ns=D+1,
                       end_ns=D+180*S, columns=["ts_start"], data_root=tmp_path)
    assert selected["ts_start"].to_pylist() == [D+60*S, D+120*S]
    empty = dr.read("ohlcv", CONTRACT, date=DAY, interval="1m",
                    start_ns=D+1, end_ns=D+60*S-1, data_root=tmp_path)
    assert empty.num_rows == 0 and empty.schema.equals(OHLCV_SCHEMA)


def test_window_full_containment_and_table_filter_agree(tmp_path):
    us = research_intervals("ES", date.fromisoformat(DAY), "us")[0]
    # One-hour bars around the half-hour US opening.
    width = 3600*S
    lower = us.start_ns//width*width
    upper = us.end_ns//width*width
    tape(tmp_path, DAY, [lower, lower+width, upper-width, upper])
    generate(tmp_path, ("1h", "1d"))
    bars = dr.read("ohlcv", CONTRACT, date=DAY, interval="1h", data_root=tmp_path)
    filtered = dr.read("ohlcv", CONTRACT, date=DAY, interval="1h", window="us", data_root=tmp_path)
    assert filtered.equals(dr.filter_window(bars, "ES", DAY, "us"))
    assert filtered["ts_start"].to_pylist() == [lower+width, upper-width]
    assert dr.read("ohlcv", CONTRACT, date=DAY, interval="1d", window="us",
                   data_root=tmp_path).num_rows == 0
    with pytest.raises(ValueError, match="both ts_start and ts_end"):
        dr.filter_window(bars.select(["ts_start"]), "ES", DAY, "us")


def test_empty_anchor_and_no_implicit_generation(tmp_path):
    tape(tmp_path, DAY, [])
    with pytest.raises(FileNotFoundError):
        dr.read("ohlcv", CONTRACT, date=DAY, interval="1m", data_root=tmp_path)
    assert not (tmp_path/"audits").exists()
    generate(tmp_path, ("1m",))
    assert dr.dates(CONTRACT, dataset="ohlcv", interval="1m", data_root=tmp_path) == [DAY]
    assert dr.read("ohlcv", CONTRACT, date=DAY, interval="1m",
                   data_root=tmp_path).schema.equals(OHLCV_SCHEMA)
    assert dr.read("ohlcv", CONTRACT, date=DAY, interval="1m",
                   data_root=tmp_path).num_rows == 0


@pytest.mark.parametrize("operation", [
    lambda root: dr.read("ohlcv", CONTRACT, date=DAY, data_root=root),
    lambda root: dr.scan("ohlcv", CONTRACT, date=DAY, data_root=root),
    lambda root: dr.contracts("ES", dataset="ohlcv", data_root=root),
    lambda root: dr.dates("ES", dataset="ohlcv", data_root=root),
    lambda root: dr.schema("ohlcv", data_root=root),
    lambda root: dr.partition_lineage("ohlcv", CONTRACT, DAY, data_root=root),
])
def test_interval_is_required(tmp_path, operation):
    with pytest.raises(ValueError, match="explicit interval"):
        operation(tmp_path)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("dataset", ["mbo", "mbp1", "trades"])
def test_interval_rejected_for_events(tmp_path, dataset):
    with pytest.raises(ValueError, match="only supported"):
        dr.read(dataset, CONTRACT, date=DAY, interval="1s", data_root=tmp_path)
    with pytest.raises(ValueError, match="only supported"):
        dr.dates(CONTRACT, dataset=dataset, interval="1s", data_root=tmp_path)
    with pytest.raises(ValueError, match="only supported"):
        dr.schema(dataset, interval="1s", data_root=tmp_path)


def test_single_file_schema_drift_rejected(tmp_path):
    path = ohlcv_partition_path(CONTRACT, DAY, "1s", tmp_path)
    path.parent.mkdir(parents=True)
    pq.write_table(pa.table({"ts_start": pa.array([D], type=pa.uint64())}), path)
    with pytest.raises(ValueError, match="Inconsistent OHLCV"):
        dr.read("ohlcv", CONTRACT, date=DAY, interval="1s", data_root=tmp_path)
