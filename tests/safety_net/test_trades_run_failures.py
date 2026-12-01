"""Failure isolation and persistent reporting around partition publication."""
import importlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived.execution import AuditWriteError
from DestinyResearch.data.derived.reporting import AuditJournal
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


builder = importlib.import_module("DestinyResearch.data.derived.build_trades")
execution = importlib.import_module("DestinyResearch.data.derived.execution")
CONTRACT = "ESZ25"
DAYS = ("20251001", "20251002", "20251003")


@pytest.fixture
def corpus(tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.0", "a" * 40))
    for day in DAYS:
        path = partition_path("mbo", CONTRACT, day, tmp_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_batches([], schema=NORMALIZED_MBO_SCHEMA), path)
    return tmp_path


def _execute(root, **kwargs):
    plan = dr.plan_trades(all_products=True, data_root=root)
    return dr.execute_trades_plan(plan, confirm_plan_id=plan.plan_id, progress=False, **kwargs)


def _outcomes(report):
    return report.partitions["outcome"].to_pylist()


@pytest.mark.parametrize("policy,expected", [
    ("stop", ["PUBLISHED", "FAILED", "NOT_RUN"]),
    ("continue", ["PUBLISHED", "FAILED", "PUBLISHED"]),
])
def test_local_failure_isolated_and_resume(corpus, monkeypatch, policy, expected):
    real = execution.build_trades_partition

    def fail_one(contract, day, **kwargs):
        if day.strftime("%Y%m%d") == DAYS[1]:
            raise ValueError("injected local integrity defect")
        return real(contract, day, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(execution, "build_trades_partition", fail_one)
        report = _execute(corpus, on_error=policy)
    assert _outcomes(report) == expected
    assert report.status == ("STOPPED" if policy == "stop" else "COMPLETED_WITH_ISSUES")
    assert report.failures.num_rows == 1
    resumed = _execute(corpus)
    assert resumed.summary["published"] == expected.count("FAILED") + expected.count("NOT_RUN")
    assert resumed.summary["skipped"] == expected.count("PUBLISHED")


def test_late_source_change_stops_even_continue(corpus, monkeypatch):
    real = execution.build_trades_partition

    def change_next(*args, **kwargs):
        result = real(*args, **kwargs)
        path = partition_path("mbo", CONTRACT, DAYS[1], corpus)
        with path.open("ab") as fh:
            fh.write(b"changed")
        return result

    monkeypatch.setattr(execution, "build_trades_partition", change_next)
    report = _execute(corpus, on_error="continue")
    assert _outcomes(report) == ["PUBLISHED", "FAILED", "NOT_RUN"]
    assert report.summary["stop_reason"] == "PRECONDITION_CHANGED"


@pytest.mark.parametrize("fault", ["io", "git", "unknown"])
def test_systemic_failure_stops_even_continue(corpus, monkeypatch, fault):
    from DestinyResearch.data.derived.build_trades import GeneratorContextError

    def fail(*args, **kwargs):
        if fault == "io":
            raise OSError("disk full")
        if fault == "git":
            raise GeneratorContextError("dirty worktree")
        raise RuntimeError("unexpected failure")

    monkeypatch.setattr(execution, "build_trades_partition", fail)
    report = _execute(corpus, on_error="continue")
    assert report.status == "STOPPED"
    assert _outcomes(report) == ["FAILED", "NOT_RUN", "NOT_RUN"]


def test_audit_initialization_failure_prevents_generation(corpus, monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("audit unavailable")

    monkeypatch.setattr(execution, "AuditJournal", fail)
    with pytest.raises(AuditWriteError, match="no generation attempted"):
        _execute(corpus)
    assert not (corpus / "derived").exists()


def test_journal_failure_after_publication_retains_published_outcome(corpus, monkeypatch):
    real = AuditJournal.append

    def fail(self, event):
        if event["event"] == "OUTCOME":
            raise OSError("journal full")
        real(self, event)

    monkeypatch.setattr(AuditJournal, "append", fail)
    report = _execute(corpus, on_error="continue")
    assert report.status == "AUDIT_FAILED"
    assert _outcomes(report) == ["PUBLISHED", "NOT_RUN", "NOT_RUN"]
    assert report.summary["published"] == 1 and report.summary["failed"] == 0
    assert report.audit_errors
    assert partition_path("trades", CONTRACT, DAYS[0], corpus).is_file()
    assert json.loads((report.report_dir / "summary.json").read_text())["status"] == "AUDIT_FAILED"


@pytest.mark.parametrize("method,missing", [
    ("write_partitions", "partitions.parquet"), ("write_summary", "summary.json"),
    ("close", None),
])
def test_final_audit_error_does_not_invalidate_tapes(corpus, monkeypatch, method, missing):
    original = getattr(AuditJournal, method)

    def fail(self, *args, **kwargs):
        if method == "close":
            original(self)
        raise OSError("injected audit failure")

    monkeypatch.setattr(AuditJournal, method, fail)
    report = _execute(corpus)
    assert report.status == "AUDIT_FAILED"
    assert _outcomes(report) == ["PUBLISHED"] * 3
    assert report.audit_errors
    if missing:
        assert not (report.report_dir / missing).exists()
    assert all(partition_path("trades", CONTRACT, day, corpus).exists() for day in DAYS)


def test_interrupt_after_publication_before_return_requires_reconciliation(corpus, monkeypatch):
    real = execution.build_trades_partition

    def interrupt(*args, **kwargs):
        real(*args, **kwargs)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(execution, "build_trades_partition", interrupt)
        report = _execute(corpus)
    assert report.status == "INTERRUPTED"
    assert _outcomes(report) == ["UNKNOWN", "NOT_RUN", "NOT_RUN"]
    assert partition_path("trades", CONTRACT, DAYS[0], corpus).exists()
    resumed = _execute(corpus)
    assert resumed.summary["skipped"] == 1 and resumed.summary["published"] == 2


def test_audit_symlink_refused_before_any_publication(corpus, tmp_path):
    elsewhere = tmp_path / "external"
    elsewhere.mkdir()
    (corpus / "audits").symlink_to(elsewhere, target_is_directory=True)
    with pytest.raises(AuditWriteError):
        _execute(corpus)
    assert not (corpus / "derived").exists()
    assert not list(elsewhere.iterdir())


def test_start_journal_failure_does_not_attempt_partition(corpus, monkeypatch):
    def fail(self, event):
        raise OSError("journal unavailable before build")

    monkeypatch.setattr(AuditJournal, "append", fail)
    report = _execute(corpus)
    assert report.status == "AUDIT_FAILED"
    assert _outcomes(report) == ["NOT_RUN"] * 3
    assert not (corpus / "derived").exists()


def test_metrics_failure_after_publication_is_separate_from_data_failure(corpus, monkeypatch):
    def fail(result):
        raise ValueError("injected metrics error")

    monkeypatch.setattr(execution, "_published", fail)
    report = _execute(corpus)
    assert report.status == "AUDIT_FAILED"
    assert _outcomes(report) == ["PUBLISHED", "NOT_RUN", "NOT_RUN"]
    assert not report.summary["metrics_complete"]
    assert report.summary["published_with_metrics"] == 0
    assert report.summary["source_events_per_second"] is None
    assert partition_path("trades", CONTRACT, DAYS[0], corpus).is_file()
