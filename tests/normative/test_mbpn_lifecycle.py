"""RD.2.B.6 operational lifecycle qualification on isolated synthetic roots.

These tests do not qualify real vendor depth or benchmark performance.
Legacy MBP-1 is a frozen reference, never a generation destination.
"""
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived import build_mbpn as builder
from DestinyResearch.data.paths import partition_path
from reconstruction.build_mbp1 import MBP1_SCHEMA, reconstruct_day
from test_diagnose_mbpn_inputs import CONTRACT, DAY, event, write_mbo
from test_mbpn_core import deep_events
from test_mbpn_freshness import rewrite


@pytest.fixture(autouse=True)
def identity(monkeypatch):
    monkeypatch.setattr(builder, "_identity", lambda: GeneratorIdentity("1.0.0", "a"*40))


def plan(root, depths=(5, 10), **kwargs):
    return dr.plan_mbpn(contracts=[CONTRACT], date=DAY, depths=depths,
                        data_root=root, batch_size=3, **kwargs)


def execute(p):
    return dr.execute_mbpn_plan(p, confirm_plan_id=p.plan_id, progress=False)


def frozen(path):
    return path.read_bytes(), path.stat().st_mtime_ns


def test_incremental_lifecycle_and_frozen_legacy(tmp_path):
    source = write_mbo(tmp_path, deep_events())
    legacy = partition_path("mbp1", CONTRACT, DAY, tmp_path)
    reconstruct_day(source, legacy, "ES", CONTRACT)
    reference = frozen(legacy)
    input_before = frozen(source)
    p = plan(tmp_path)
    assert p.partitions["action"].to_pylist() == ["BUILD", "BUILD"]
    result = execute(p)
    assert result.status == "COMPLETED"
    assert result.summary["published"] == 2
    assert result.summary["source_counts_basis"] == "per_published_depth_replay"
    assert result.summary["source_rows"] == 2 * len(deep_events())
    for n in (5, 10):
        per_depth = result.summary["by_depth"][str(n)]
        assert per_depth["published"] == 1
        assert per_depth["source_rows"] == len(deep_events())
        assert per_depth["snapshots"] > 0
        assert per_depth["bytes_per_snapshot"] > 0
        assert per_depth["source_events_per_build_second"] > 0
        assert per_depth["metrics_complete"]
    assert json.loads((result.report_dir/"summary.json").read_text()) == result.summary
    paths = {n: dr.mbpn_partition_path(CONTRACT, DAY, n, tmp_path) for n in (1, 5, 10)}
    assert not paths[1].exists()
    for n in (5, 10):
        table = dr.read("mbpn", CONTRACT, date=DAY, depth=n, data_root=tmp_path)
        # Compare actual historical-format data, without attaching Hive fields.
        with pq.ParquetFile(legacy) as old:
            assert table.select(MBP1_SCHEMA.names).equals(old.read(), check_metadata=False)
    assert frozen(source) == input_before
    assert frozen(legacy) == reference

    # A missing depth is independently materialized, not inferred from MBP-10.
    repeat = plan(tmp_path, (1, 5, 10), mode="stale")
    assert repeat.partitions["action"].to_pylist() == ["BUILD", "SKIP", "SKIP"]
    existing = {n: frozen(paths[n]) for n in (5, 10)}
    assert execute(repeat).summary["published"] == 1
    assert existing == {n: frozen(paths[n]) for n in (5, 10)}

    # Change MBO, leave legacy untouched, rebuild only approved depth.
    write_mbo(tmp_path, [event("ADD", price=100, size=17)])
    changed = frozen(source)
    before_other = {n: frozen(paths[n]) for n in (1, 10)}
    p = plan(tmp_path, (5,), mode="stale")
    assert p.partitions["action"].to_pylist() == ["REBUILD"]
    assert execute(p).summary["published"] == 1
    assert dr.inspect_mbpn_partition(tmp_path, CONTRACT, DAY, 5, full=True).freshness == "UP_TO_DATE"
    assert dr.inspect_mbpn_partition(tmp_path, CONTRACT, DAY, 10, full=True).freshness == "STALE"
    assert before_other == {n: frozen(paths[n]) for n in (1, 10)}
    assert frozen(source) == changed
    assert frozen(legacy) == reference
    assert dr.read("mbpn", CONTRACT, date=DAY, depth=5, data_root=tmp_path)[
        "bid_sz_00"].to_pylist() == [17]


def test_invalid_deep_output_report_then_explicit_repair(tmp_path):
    write_mbo(tmp_path, deep_events())
    assert execute(plan(tmp_path, (5,))).status == "COMPLETED"
    target = dr.mbpn_partition_path(CONTRACT, DAY, 5, tmp_path)
    def edit(rows):
        row = next(r for r in rows if r["bid_sz_04"] is not None)
        row["bid_sz_04"] += 1
    rewrite(target, edit_rows=edit)
    broken = frozen(target)
    p = plan(tmp_path, (5,), mode="missing", verification="full")
    assert p.partitions["action"].to_pylist() == ["REPORT"]
    report = execute(p)
    assert report.status == "COMPLETED_WITH_ISSUES"
    assert report.summary["reported"] == 1
    assert frozen(target) == broken
    p = plan(tmp_path, (5,), mode="stale")
    assert p.partitions["action"].to_pylist() == ["REBUILD"]
    assert execute(p).summary["published"] == 1
    p = plan(tmp_path, (5,), mode="stale")
    assert p.partitions["action"].to_pylist() == ["SKIP"]
    assert execute(p).summary["skipped"] == 1


def test_invalid_source_rebuild_preserves_published_target(tmp_path):
    source = write_mbo(tmp_path, [event("ADD")])
    assert execute(plan(tmp_path, (5,))).status == "COMPLETED"
    target = dr.mbpn_partition_path(CONTRACT, DAY, 5, tmp_path)
    before = frozen(target)
    write_mbo(tmp_path, [event("ADD"), event("ADD")])  # Duplicate active order.
    invalid = frozen(source)
    p = plan(tmp_path, (5,), mode="stale")
    assert p.partitions["action"].to_pylist() == ["REBUILD"]
    report = execute(p)
    assert report.status == "STOPPED"
    assert report.summary["failed"] == 1
    assert report.summary["published"] == 0
    assert "duplicate" in report.partitions["detail"][0].as_py().lower()
    assert frozen(target) == before
    assert frozen(source) == invalid
    assert list(target.parent.iterdir()) == [target]


def test_inventory_footers_only_and_optional_depths(tmp_path, monkeypatch):
    write_mbo(tmp_path, [])
    assert execute(plan(tmp_path, (10,))).status == "COMPLETED"
    def forbidden(*args, **kwargs):
        raise AssertionError("Inventory must not read events or generate")
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", forbidden)
    monkeypatch.setattr(dr, "execute_mbpn_plan", forbidden)
    inv = dr.inventory(data_root=tmp_path)
    parts = [r for r in inv.partitions.to_pylist() if r["dataset"] == "mbpn"]
    assert len(parts) == 1 and parts[0]["depth"] == 10 and parts[0]["status"] == "empty"
    coverage = [r for r in inv.coverage.to_pylist() if r["dataset"] == "mbpn"]
    assert {r["depth"] for r in coverage} == {10}
    assert not [r for r in inv.issues.to_pylist() if "depth=" in r["path"]]
    assert inv.parity["status"].to_pylist() == ["mbo_only"]
