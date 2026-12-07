"""RD.2.B.3/B.4: explicit generation approval, public readers and isolation."""
from dataclasses import replace
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.derived import build_mbpn as builder
from DestinyResearch.data.derived.build_trades import BuildPreconditionError
from DestinyResearch.data.derived.mbpn_core import mbpn_schema
from DestinyResearch.data.paths import partition_path
from DestinyResearch.data.common.lineage import GeneratorIdentity
from test_diagnose_mbpn_inputs import CONTRACT, DAY, event, write_mbo
from test_mbpn_core import deep_events

NEXT = "2025-10-02"


@pytest.fixture(autouse=True)
def identity(monkeypatch):
    monkeypatch.setattr(builder, "_identity", lambda: GeneratorIdentity("1.0.0", "a"*40))


def plan(root, depths=(1, 5, 10), **kwargs):
    return dr.plan_mbpn(contracts=[CONTRACT], date=DAY, depths=depths,
                        data_root=root, batch_size=3, **kwargs)


def execute(p):
    return dr.execute_mbpn_plan(p, confirm_plan_id=p.plan_id, progress=False)


def test_build_skip_reader_lineage_and_inventory(tmp_path):
    source = write_mbo(tmp_path, deep_events())
    before = source.read_bytes()
    p = plan(tmp_path)
    assert p.executable and isinstance(p, dr.MBPNPlan)
    assert p.partitions["action"].to_pylist() == ["BUILD"]*3
    assert not (tmp_path/"audits").exists()
    assert not (tmp_path/"reconstructed").exists()
    report = execute(p)
    assert report.status == "COMPLETED", report.summary
    assert report.summary["published"] == 3
    assert report.summary["source_rows"] == 3*len(deep_events())
    assert report.partitions["depth"].to_pylist() == [1, 5, 10]
    assert (report.report_dir/"events.jsonl").exists()
    assert pq.read_table(report.report_dir/"plan.parquet").equals(p.partitions)
    assert json.loads((report.report_dir/"run.json").read_text())["dataset_metadata"] == {
        "depths": [1, 5, 10]}
    assert source.read_bytes() == before
    tables = [dr.read("mbpn", CONTRACT, date=DAY, depth=n, data_root=tmp_path)
              for n in p.depths]
    assert all(t.schema.equals(mbpn_schema(n)) for t, n in zip(tables, p.depths))
    assert tables[2].select(tables[1].schema.names).equals(tables[1])
    assert tables[1].select(tables[0].schema.names).equals(tables[0])
    assert dr.contracts("ES", dataset="mbpn", depth=5, data_root=tmp_path) == [CONTRACT]
    assert dr.dates(CONTRACT, dataset="mbpn", depth=10, data_root=tmp_path) == [DAY]
    assert dr.schema("mbpn", depth=5, data_root=tmp_path).equals(mbpn_schema(5))
    assert dr.partition_lineage("mbpn", CONTRACT, DAY, depth=10, data_root=tmp_path)[
        "destiny.depth"] == "10"
    with dr.scan("mbpn", CONTRACT, date=DAY, depth=5, data_root=tmp_path,
                 columns=["bid_sz_04"], batch_size=2) as reader:
        assert all(b.num_rows <= 2 for b in reader)
    inv = dr.inventory(data_root=tmp_path)
    rows = [r for r in inv.partitions.to_pylist() if r["dataset"] == "mbpn"]
    assert sorted(r["depth"] for r in rows) == [1, 5, 10]
    assert all(r["status"] == "ok" for r in rows)
    assert inv.parity["status"].to_pylist() == ["mbo_only"]  # Legacy stays separate.
    files = [dr.mbpn_partition_path(CONTRACT, DAY, n, tmp_path) for n in p.depths]
    frozen = {f: (f.read_bytes(), f.stat().st_mtime_ns) for f in files}
    repeat = plan(tmp_path, mode="stale")
    assert repeat.partitions["action"].to_pylist() == ["SKIP"]*3
    assert execute(repeat).summary["skipped"] == 3
    assert frozen == {f: (f.read_bytes(), f.stat().st_mtime_ns) for f in files}


def test_wrong_confirmation_and_modified_plan_no_writes(tmp_path):
    write_mbo(tmp_path, [event("ADD")])
    p = plan(tmp_path, (5,))
    with pytest.raises(ValueError, match="Confirmation"):
        dr.execute_mbpn_plan(p, confirm_plan_id="wrong", progress=False)
    with pytest.raises(ValueError, match="Confirmation"):
        execute(replace(p, batch_size=10))
    with pytest.raises(ValueError, match="Confirmation"):
        execute(replace(p, depths=(10,)))
    assert not (tmp_path/"audits").exists()


def test_source_and_destination_change_block_before_any_audit(tmp_path):
    write_mbo(tmp_path, [event("ADD")])
    p = plan(tmp_path, (5,))
    write_mbo(tmp_path, [event("ADD", size=20)])
    with pytest.raises(BuildPreconditionError):
        execute(p)
    p = plan(tmp_path, (5,))
    dest = dr.mbpn_partition_path(CONTRACT, DAY, 5, tmp_path)
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"existing")
    with pytest.raises(BuildPreconditionError):
        execute(p)
    assert dest.read_bytes() == b"existing"
    assert not (tmp_path/"audits").exists()


def test_discovery_change_blocks(tmp_path):
    write_mbo(tmp_path, [event("ADD")])
    p = dr.plan_mbpn(products=["ES"], depths=[5], data_root=tmp_path)
    write_mbo(tmp_path, [event("ADD")], day=NEXT)
    with pytest.raises(BuildPreconditionError, match="discovery changed"):
        execute(p)
    assert not (tmp_path/"audits").exists()


def test_scope_and_orphan_depth_are_explicit(tmp_path):
    write_mbo(tmp_path, [])
    write_mbo(tmp_path, [], day=NEXT)
    assert execute(plan(tmp_path, (10,))).status == "COMPLETED"
    partition_path("mbo", CONTRACT, DAY, tmp_path).unlink()
    p = dr.plan_mbpn(contracts=[CONTRACT], depths=[5, 10], data_root=tmp_path)
    assert [(r["partition_date"], r["depth"], r["action"]) for r in p.partitions.to_pylist()] == [
        (DAY, 10, "BLOCK"), (NEXT, 5, "BUILD"), (NEXT, 10, "BUILD")]
    assert not p.executable
    assert plan(tmp_path, (1,)).partitions["action"].to_pylist() == ["BLOCK"]


def test_quick_stale_requires_verification_force_rebuild(tmp_path):
    write_mbo(tmp_path, [event("ADD")])
    execute(plan(tmp_path, (5,)))
    assert plan(tmp_path, (5,), mode="stale", verification="quick").partitions[
        "action"].to_pylist() == ["VERIFY"]
    assert not plan(tmp_path, (5,), mode="stale", verification="quick").executable
    force = plan(tmp_path, (5,), mode="force")
    assert force.partitions["action"].to_pylist() == ["REBUILD"]
    assert execute(force).summary["published"] == 1


def test_partial_failure_then_new_plan(tmp_path, monkeypatch):
    write_mbo(tmp_path, [event("ADD")])
    p = plan(tmp_path)
    real = builder.build_mbpn_partition
    def fail(contract, date, depth, **kwargs):
        if depth == 5:
            raise ValueError("injected local failure")
        return real(contract, date, depth, **kwargs)
    monkeypatch.setattr(builder, "build_mbpn_partition", fail)
    report = execute(p)
    assert report.status == "STOPPED"
    assert report.partitions["outcome"].to_pylist() == ["PUBLISHED", "FAILED", "NOT_RUN"]
    monkeypatch.setattr(builder, "build_mbpn_partition", real)
    resume = plan(tmp_path, mode="stale")
    assert resume.partitions["action"].to_pylist() == ["SKIP", "BUILD", "BUILD"]
    assert execute(resume).summary["published"] == 2


def test_interrupt_marks_unknown_and_requires_new_plan(tmp_path, monkeypatch):
    write_mbo(tmp_path, [event("ADD")])
    p = plan(tmp_path)
    real = builder.build_mbpn_partition
    def interrupt(*args, **kwargs):
        if args[2] == 5:
            raise KeyboardInterrupt
        return real(*args, **kwargs)
    monkeypatch.setattr(builder, "build_mbpn_partition", interrupt)
    report = execute(p)
    assert report.status == "INTERRUPTED"
    assert report.partitions["outcome"].to_pylist() == ["PUBLISHED", "UNKNOWN", "NOT_RUN"]


@pytest.mark.parametrize("depths", [[], [5, 5], [True], [2], "5"])
def test_invalid_depth_scope(tmp_path, depths):
    with pytest.raises(ValueError):
        plan(tmp_path, depths)


def test_read_does_not_generate_or_fallback(tmp_path):
    write_mbo(tmp_path, [])
    with pytest.raises(FileNotFoundError):
        dr.read("mbpn", CONTRACT, date=DAY, depth=1, data_root=tmp_path)
    assert not (tmp_path/"reconstructed").exists()
    with pytest.raises(ValueError):
        dr.read("mbpn", CONTRACT, date=DAY, data_root=tmp_path)
    with pytest.raises(ValueError):
        dr.read("mbo", CONTRACT, date=DAY, depth=1, data_root=tmp_path)
    with pytest.raises(ValueError):
        dr.read("mbpn", CONTRACT, date=DAY, depth=1, interval="1s", data_root=tmp_path)
    assert execute(plan(tmp_path, (1,))).status == "COMPLETED"
    table = dr.read("mbpn", CONTRACT, date=DAY, depth=1, data_root=tmp_path)
    assert table.num_rows == 0 and table.schema.equals(mbpn_schema(1))
    with pytest.raises(FileNotFoundError):
        dr.read("mbp1", CONTRACT, date=DAY, data_root=tmp_path)


def test_wrong_single_file_schema_rejected(tmp_path):
    dest = dr.mbpn_partition_path(CONTRACT, DAY, 5, tmp_path)
    dest.parent.mkdir(parents=True)
    pq.write_table(pa.table({"ts_recv": pa.array([1], type=pa.uint64())}), dest)
    with pytest.raises(ValueError, match="Inconsistent MBP-N"):
        dr.read("mbpn", CONTRACT, date=DAY, depth=5, data_root=tmp_path)


def test_incomplete_discovery_blocks_symlink(tmp_path):
    source = write_mbo(tmp_path, [])
    alias = source.with_name(source.name.replace("20251001", "20251002"))
    alias.symlink_to(source)
    p = dr.plan_mbpn(products=["ES"], depths=[5], data_root=tmp_path)
    assert not p.discovery_complete and not p.executable
    assert not (tmp_path/"audits").exists()
