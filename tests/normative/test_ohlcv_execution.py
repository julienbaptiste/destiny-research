"""Approved execution, source-set changes, and audit safety on real Parquet."""
from dataclasses import replace
import json

import pyarrow as pa
import pytest

from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived import build_ohlcv as builder
from DestinyResearch.data.derived.build_trades import BuildPreconditionError
from DestinyResearch.data.derived.ohlcv_execution import execute_ohlcv_plan
from DestinyResearch.data.derived.ohlcv_planning import plan_ohlcv
from DestinyResearch.data.derived.reporting import AuditJournal
from DestinyResearch.data.paths import ohlcv_partition_path
from test_ohlcv_freshness import CONTRACT, DAY, NEXT, D, N, tape


@pytest.fixture(autouse=True)
def identity(monkeypatch):
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.1", "a"*40))


def plan(root, mode="missing", intervals=("1s", "1m"), **kwargs):
    return plan_ohlcv(contracts=[CONTRACT], intervals=intervals, mode=mode,
                      data_root=root, **kwargs)


def execute(value, **kwargs):
    return execute_ohlcv_plan(value, confirm_plan_id=value.plan_id, progress=False, **kwargs)


def test_build_skip_verify_report_and_force(tmp_path):
    tape(tmp_path, DAY, [D, D+1])
    first = execute(plan(tmp_path))
    assert first.status == "COMPLETED"
    assert first.summary["published"] == 2
    assert first.summary["index_status"] == "PUBLISHED"
    assert first.report_dir.parent == tmp_path/"audits"/"generation"/"ohlcv"
    assert first.partitions["bar_count"].to_pylist() == [1, 1]
    stats = json.loads(first.partitions["statistics_json"][0].as_py())
    assert stats["eligible"] == {"count": 2, "volume": 2}
    assert (first.report_dir/"events.jsonl").is_file()
    assert (first.report_dir/"plan.parquet").is_file()
    assert (first.report_dir/"summary.json").is_file()
    assert (first.report_dir/"partitions.parquet").is_file()
    assert json.loads((first.report_dir/"run.json").read_text())["dataset_metadata"] == {
        "intervals": ["1s", "1m"]}
    paths = [ohlcv_partition_path(CONTRACT, DAY, i, tmp_path) for i in ("1s", "1m")]
    before = [p.read_bytes() for p in paths]
    second = execute(plan(tmp_path))
    assert second.summary["skipped"] == 2
    assert [p.read_bytes() for p in paths] == before
    verify = plan(tmp_path, "stale", verification="quick")
    assert not verify.executable
    assert verify.partitions["action"].to_pylist() == ["VERIFY", "VERIFY"]
    with pytest.raises(ValueError, match="not executable"):
        execute(verify)
    assert execute(plan(tmp_path, "stale")).summary["skipped"] == 2
    tape(tmp_path, DAY, [D+1], price=99)
    stale = plan(tmp_path, "missing", verification="full")
    assert stale.partitions["action"].to_pylist() == ["REPORT", "REPORT"]
    assert execute(stale).summary["reported"] == 2
    assert [p.read_bytes() for p in paths] == before
    assert execute(plan(tmp_path, "stale")).summary["published"] == 2
    assert execute(plan(tmp_path, "force")).summary["published"] == 2
    assert plan(tmp_path, "stale").partitions["freshness"].to_pylist() == ["UP_TO_DATE", "UP_TO_DATE"]


def test_wrong_confirmation_and_modified_plan_rejected_without_writes(tmp_path):
    tape(tmp_path, DAY, [D])
    approved = plan(tmp_path)
    with pytest.raises(ValueError, match="confirmation"):
        execute_ohlcv_plan(approved, confirm_plan_id="wrong", progress=False)
    col = approved.partitions.schema.get_field_index("action")
    changed = approved.partitions.set_column(col, "action", pa.array(["SKIP", "BUILD"]))
    with pytest.raises(ValueError, match="contents differ"):
        execute(replace(approved, partitions=changed))
    assert not (tmp_path/"audits").exists()
    assert not (tmp_path/"derived"/"ohlcv").exists()


@pytest.mark.parametrize("change", ["new_tape", "modified_tape", "removed_tape", "destination"])
def test_preflight_refuses_changed_inventory_before_any_write(tmp_path, change):
    path = tape(tmp_path, DAY, [D])
    approved = plan(tmp_path)
    if change == "new_tape":
        tape(tmp_path, "2025-10-20", [D+1])
    elif change == "modified_tape":
        tape(tmp_path, DAY, [D+2])
    elif change == "removed_tape":
        path.unlink()
    else:
        dest = ohlcv_partition_path(CONTRACT, DAY, "1m", tmp_path)
        dest.parent.mkdir(parents=True)
        dest.write_bytes(b"external output")
    with pytest.raises(BuildPreconditionError, match="replan"):
        execute(approved)
    assert not (tmp_path/"audits").exists()
    assert not ohlcv_partition_path(CONTRACT, DAY, "1s", tmp_path).exists()


@pytest.mark.parametrize("existing", [False, True])
def test_new_source_after_validation_blocks_publication(tmp_path, monkeypatch, existing):
    tape(tmp_path, DAY, [D])
    dest = ohlcv_partition_path(CONTRACT, DAY, "1s", tmp_path)
    if existing:
        execute(plan(tmp_path, intervals=("1s",)))
        old = dest.read_bytes()
    approved = plan(tmp_path, "force", intervals=("1s",))
    validate = builder.validate_staged_ohlcv

    def mutate(*args, **kwargs):
        result = validate(*args, **kwargs)
        tape(tmp_path, "2025-10-20", [D+1])
        return result

    monkeypatch.setattr(builder, "validate_staged_ohlcv", mutate)
    result = execute(approved, on_error="continue")
    assert result.status == "STOPPED"
    assert result.summary["failed"] == 1
    assert result.summary["published"] == 0
    assert result.partitions["reason_code"].to_pylist() == ["PRECONDITION_CHANGED"]
    if existing:
        assert dest.read_bytes() == old
    else:
        assert not dest.exists()
    assert not list(tmp_path.rglob("*.tmp"))


def test_local_failure_continue_and_partial_publication(tmp_path, monkeypatch):
    tape(tmp_path, DAY, [D])
    approved = plan(tmp_path)
    original = builder.build_ohlcv_partition

    def fail(contract, day, interval, **kwargs):
        if interval == "1s":
            raise ValueError("injected local validation failure")
        return original(contract, day, interval, **kwargs)

    monkeypatch.setattr(builder, "build_ohlcv_partition", fail)
    report = execute(approved, on_error="continue")
    assert report.status == "COMPLETED_WITH_ISSUES"
    assert report.partitions["outcome"].to_pylist() == ["FAILED", "PUBLISHED"]
    assert not ohlcv_partition_path(CONTRACT, DAY, "1s", tmp_path).exists()
    assert ohlcv_partition_path(CONTRACT, DAY, "1m", tmp_path).is_file()


def test_audit_error_does_not_relabel_known_publication(tmp_path, monkeypatch):
    tape(tmp_path, DAY, [D])
    approved = plan(tmp_path)
    append = AuditJournal.append

    def fail(self, event):
        if event["event"] == "OUTCOME":
            raise OSError("injected journal failure")
        return append(self, event)

    monkeypatch.setattr(AuditJournal, "append", fail)
    report = execute(approved)
    assert report.status == "AUDIT_FAILED"
    assert report.partitions["outcome"].to_pylist() == ["PUBLISHED", "NOT_RUN"]
    assert report.audit_errors
    assert ohlcv_partition_path(CONTRACT, DAY, "1s", tmp_path).is_file()
    assert not ohlcv_partition_path(CONTRACT, DAY, "1m", tmp_path).exists()
