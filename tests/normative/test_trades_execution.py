"""End-to-end orchestration on synthetic canonical partitions."""
from dataclasses import replace
import importlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived.build_trades import BuildPreconditionError
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


builder = importlib.import_module("DestinyResearch.data.derived.build_trades")
CONTRACT = "ESZ25"
DAYS = ("20251001", "20251002")


def _source(root, day, *, price=100):
    path = partition_path("mbo", CONTRACT, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [dict(ts_event=i, ts_recv=i, venue="CME", product="ES", contract=CONTRACT,
                 action=action, side="BID", price=price, size=i+1, order_id=i,
                 flags=0, norm_flags=0, sequence=i, subsequence=0,
                 publisher_id=1, instrument_id=2)
            for i, action in enumerate(("ADD", "TRADE", "TRADE"))]
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA), path)
    return path


@pytest.fixture
def corpus(tmp_path, monkeypatch):
    for day in DAYS:
        _source(tmp_path, day)
    calls = []

    def identity(*args, **kwargs):
        calls.append(True)
        return GeneratorIdentity("1.0.0", "a" * 40)

    monkeypatch.setattr(builder, "resolve_git_identity", identity)
    return tmp_path, calls


def _plan(root, mode="missing", **kwargs):
    return dr.plan_trades(contracts=[CONTRACT], mode=mode, data_root=root, **kwargs)


def _execute(plan, **kwargs):
    return dr.execute_trades_plan(plan, confirm_plan_id=plan.plan_id, progress=False, **kwargs)


def test_build_skip_verify_and_force(corpus):
    root, calls = corpus
    first = _execute(_plan(root))
    assert first.status == "COMPLETED"
    assert first.summary["published"] == 2
    assert first.summary["source_row_count"] == 6
    assert first.summary["trade_count"] == 4
    assert first.summary["trade_volume"] == 10
    assert len(calls) == 3  # Run identity + one full Git check per publication.
    paths = [partition_path("trades", CONTRACT, day, root) for day in DAYS]
    snapshots = [p.read_bytes() for p in paths]
    second = _execute(_plan(root))
    assert second.summary["skipped"] == 2 and second.summary["published"] == 0
    assert [p.read_bytes() for p in paths] == snapshots
    third = _execute(_plan(root, "stale"))
    assert third.summary["skipped"] == 2
    fourth = _execute(_plan(root, "force"))
    assert fourth.summary["published"] == 2
    assert len({r.run_id for r in (first, second, third, fourth)}) == 4
    for p in paths:
        with pq.ParquetFile(p) as reader:
            assert reader.read()["size"].to_pylist() == [2, 3]


def test_wrong_confirmation_refuses_before_writes(corpus):
    root, _ = corpus
    plan = _plan(root)
    with pytest.raises(ValueError, match="confirmation"):
        dr.execute_trades_plan(plan, confirm_plan_id="wrong", progress=False)
    assert not (root / "derived").exists()
    assert not (root / "audits").exists()


@pytest.mark.parametrize("change", ["source", "destination", "source_removed"])
def test_global_preconditions_refuse_entire_run(corpus, change):
    root, _ = corpus
    plan = _plan(root)
    if change == "source":
        _source(root, DAYS[1], price=999)
    elif change == "source_removed":
        partition_path("mbo", CONTRACT, DAYS[1], root).unlink()
    else:
        dest = partition_path("trades", CONTRACT, DAYS[1], root)
        dest.parent.mkdir(parents=True)
        dest.write_bytes(b"unexpected destination")
    with pytest.raises(BuildPreconditionError):
        _execute(plan)
    assert not partition_path("trades", CONTRACT, DAYS[0], root).exists()
    assert not (root / "audits").exists()


def test_new_key_is_not_added_to_approved_scope(corpus):
    root, _ = corpus
    plan = _plan(root)
    _source(root, "20251003")
    report = _execute(plan)
    assert report.summary["published"] == 2
    assert not partition_path("trades", CONTRACT, "20251003", root).exists()


@pytest.mark.parametrize("mode", ["missing", "force"])
def test_late_destination_change_never_overwritten(corpus, monkeypatch, mode):
    root, _ = corpus
    if mode == "force":
        _execute(_plan(root))
    plan = _plan(root, mode)
    dest = partition_path("trades", CONTRACT, DAYS[0], root)
    real = builder.validate_staged_trades

    def change(*args, **kwargs):
        result = real(*args, **kwargs)
        dest.write_bytes(b"late competing revision")
        return result

    monkeypatch.setattr(builder, "validate_staged_trades", change)
    report = _execute(plan, on_error="continue")
    assert report.status == "STOPPED"
    assert report.summary["failed"] == 1 and report.summary["not_run"] == 1
    assert report.failures["reason_code"].to_pylist() == ["PRECONDITION_CHANGED"]
    assert dest.read_bytes() == b"late competing revision"
    assert not list(root.rglob("*.tmp"))


def test_blocked_or_unresolved_plan_is_not_executed(corpus):
    root, _ = corpus
    blocked = _plan(root, date="20251003")
    with pytest.raises(ValueError, match="not executable"):
        _execute(blocked)
    _execute(_plan(root))
    unresolved = _plan(root, "stale", verification="quick")
    with pytest.raises(ValueError, match="not executable"):
        _execute(unresolved)


def test_tampered_action_rejected(corpus):
    root, _ = corpus
    plan = _plan(root)
    rows = plan.partitions.to_pylist()
    rows[0]["action"] = "REBUILD"
    altered = replace(plan, partitions=pa.Table.from_pylist(rows, schema=plan.partitions.schema))
    with pytest.raises(ValueError, match="Invalid approved action"):
        _execute(altered)
    assert not (root / "audits").exists()


@pytest.mark.parametrize("kwargs", [
    {"on_error": "ignore"}, {"compression": "bz2"}, {"compression": ""},
    {"progress": 1},
])
def test_bad_execution_settings(corpus, kwargs):
    root, _ = corpus
    plan = _plan(root)
    with pytest.raises((ValueError, TypeError)):
        dr.execute_trades_plan(plan, confirm_plan_id=plan.plan_id, **kwargs)
    assert not (root / "audits").exists()


def test_missing_reports_invalid_tape_without_overwriting(corpus):
    root, _ = corpus
    dest = partition_path("trades", CONTRACT, DAYS[0], root)
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"invalid existing tape")
    plan = _plan(root)
    assert plan.partitions["action"].to_pylist() == ["REPORT", "BUILD"]
    result = _execute(plan)
    assert result.status == "COMPLETED_WITH_ISSUES"
    assert result.partitions["outcome"].to_pylist() == ["REPORTED", "PUBLISHED"]
    assert dest.read_bytes() == b"invalid existing tape"


def test_builder_rejects_mismatching_approved_hash(corpus):
    root, _ = corpus
    source = partition_path("mbo", CONTRACT, DAYS[0], root)
    expected = builder.BuildPreconditions(
        builder.partition_snapshot(root, source), None, "0" * 64
    )
    with pytest.raises(BuildPreconditionError, match="revision"):
        builder.build_trades_partition(
            CONTRACT, DAYS[0], data_root=root, _expected=expected,
        )
    assert not (root / "derived").exists()
