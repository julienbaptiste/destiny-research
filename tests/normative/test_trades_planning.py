"""Normative action matrix, explicit scope and read-only planning."""
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.derived.freshness import PartitionInspection
from DestinyResearch.data.derived.planning import planned_action
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


@pytest.mark.parametrize("mode,index", [("missing", 0), ("stale", 1), ("force", 2)])
@pytest.mark.parametrize("status,expected", [
    ("UP_TO_DATE", ("SKIP", "SKIP", "REBUILD")),
    ("UNVERIFIED", ("SKIP", "VERIFY", "REBUILD")),
    ("MISSING", ("BUILD", "BUILD", "BUILD")),
    ("STALE", ("SKIP", "REBUILD", "REBUILD")),
    ("INVALID", ("REPORT", "REBUILD", "REBUILD")),
    ("SOURCE_MISSING", ("BLOCK", "BLOCK", "BLOCK")),
])
def test_action_matrix(mode, index, status, expected):
    observation = PartitionInspection(Path("source"), Path("destination"),
                                      source_status="FOOTER_VALID", freshness=status)
    assert planned_action(mode, observation) == expected[index]


@pytest.mark.parametrize("mode", ["missing", "stale", "force"])
def test_invalid_source_always_blocks(mode):
    observation = PartitionInspection(Path("source"), Path("destination"),
                                      source_status="INVALID", freshness="MISSING")
    assert planned_action(mode, observation) == "BLOCK"


def _empty(root, dataset, contract, day):
    path = partition_path(dataset, contract, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = NORMALIZED_MBO_SCHEMA if dataset == "mbo" else TRADES_SCHEMA
    pq.write_table(pa.Table.from_batches([], schema=schema), path)
    return path


def test_observed_union_and_no_calendar_cartesian_product(tmp_path):
    _empty(tmp_path, "mbo", "ESZ25", "20251001")
    _empty(tmp_path, "mbo", "ESZ25", "20251003")
    _empty(tmp_path, "mbo", "NIYU25", "20251002")
    _empty(tmp_path, "trades", "ESZ25", "20251004")
    plan = dr.plan_trades(products=["ES"], start="20251001", end="20251005",
                          data_root=tmp_path)
    rows = plan.partitions.to_pylist()
    assert [r["partition_date"] for r in rows] == ["2025-10-01", "2025-10-03", "2025-10-04"]
    assert [r["action"] for r in rows] == ["BUILD", "BUILD", "BLOCK"]
    assert rows[-1]["freshness"] == "SOURCE_MISSING"
    assert not plan.executable
    assert plan.scope.products == ("ES",)


def test_explicit_missing_key_is_not_silently_discarded(tmp_path):
    plan = dr.plan_trades(contracts=["ESZ25"], date="20251001", data_root=tmp_path)
    assert plan.partitions.num_rows == 1
    assert plan.partitions["action"].to_pylist() == ["BLOCK"]
    assert plan.partitions["freshness"].to_pylist() == ["SOURCE_MISSING"]
    assert not plan.executable
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("kwargs", [
    {}, {"products": ["ES"], "all_products": True}, {"products": "ES"},
    {"products": []}, {"products": ["ES", "ES"]}, {"products": ["UNKNOWN"]},
    {"contracts": ["ES"]}, {"all_products": True, "start": "20251001"},
    {"all_products": True, "date": "20251001", "end": "20251002"},
    {"all_products": True, "start": "20251003", "end": "20251001"},
    {"all_products": True, "mode": "bad"}, {"all_products": True, "verification": "bad"},
    {"all_products": True, "batch_size": True},
])
def test_invalid_scope_or_settings(tmp_path, kwargs):
    with pytest.raises((TypeError, ValueError)):
        dr.plan_trades(data_root=tmp_path, **kwargs)


def test_partial_discovery_gates_broad_plan(tmp_path):
    source = _empty(tmp_path, "mbo", "ESZ25", "20251001")
    alias = source.with_name("linked.parquet")
    alias.symlink_to(source)
    plan = dr.plan_trades(all_products=True, data_root=tmp_path)
    assert not plan.discovery_complete and not plan.executable
    assert "non_regular_skipped" in plan.issues["code"].to_pylist()
    # Exact canonical key does not depend on broad traversal.
    exact = dr.plan_trades(contracts=["ESZ25"], date="20251001", data_root=tmp_path)
    assert exact.discovery_complete and exact.executable


def test_plan_read_only_and_snapshot_identity(tmp_path, monkeypatch):
    source = _empty(tmp_path, "mbo", "ESZ25", "20251001")
    before = {p: (p.stat().st_size, p.stat().st_mtime_ns)
              for p in tmp_path.rglob("*") if p.is_file()}

    def forbidden(*args, **kwargs):
        raise AssertionError("quick planner must not read event columns")

    monkeypatch.setattr(pq.ParquetFile, "iter_batches", forbidden)
    plan = dr.plan_trades(all_products=True, data_root=tmp_path)
    assert plan.executable and plan.verification == "quick"
    row = plan.partitions.to_pylist()[0]
    assert row["action"] == "BUILD" and row["source_stat"]["inode"] == source.stat().st_ino
    assert row["destination_stat"] is None
    assert row["source_path"] == source.relative_to(tmp_path).as_posix()
    assert {p: (p.stat().st_size, p.stat().st_mtime_ns)
            for p in tmp_path.rglob("*") if p.is_file()} == before
    assert not (tmp_path / "derived").exists()


def test_empty_scope_not_executable(tmp_path):
    plan = dr.plan_trades(all_products=True, data_root=tmp_path)
    assert not plan.executable
    assert "EMPTY_SCOPE" in plan.issues["code"].to_pylist()


@pytest.mark.parametrize("mode,verification", [
    ("missing", "quick"), ("force", "quick"), ("stale", "full"),
])
def test_mode_default_verification(tmp_path, mode, verification):
    plan = dr.plan_trades(all_products=True, mode=mode, data_root=tmp_path)
    assert plan.verification == verification
