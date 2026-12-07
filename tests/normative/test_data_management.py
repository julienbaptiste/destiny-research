"""Data Management V4 notebook operator gate, on temporary roots only."""
from pathlib import Path
import builtins
import importlib

import nbformat
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import config
import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


REPO = Path(__file__).resolve().parents[2]
NOTEBOOK = REPO / "notebooks" / "data_management.ipynb"
CONTRACT, DAY = "ESZ25", "20251001"


def _notebook():
    notebook = nbformat.read(NOTEBOOK, as_version=4)
    nbformat.validate(notebook)
    return notebook


def _snapshot(root):
    # Small synthetic fixtures only. Do not follow symlinked data trees.
    return {p.relative_to(root): (p.read_bytes(), p.stat().st_mtime_ns)
            for p in root.rglob("*") if p.is_file()}


def _run_all(notebook, namespace):
    for cell in notebook.cells:
        if cell.cell_type == "code":
            exec(compile(cell.source, f"{NOTEBOOK.name}:{cell.id}", "exec"), namespace)


def _run_cell(notebook, namespace, cell_id):
    cell = next(c for c in notebook.cells if c.id == cell_id)
    exec(compile(cell.source, f"{NOTEBOOK.name}:{cell.id}", "exec"), namespace)


@pytest.fixture
def local_notebook(tmp_path, monkeypatch):
    # Override the imported root before any cell is executed.
    monkeypatch.setattr(config, "DATA_ROOT", tmp_path)
    monkeypatch.chdir(REPO)
    shown = []
    monkeypatch.setattr("IPython.display.display", shown.append)
    source = partition_path("mbo", CONTRACT, DAY, tmp_path)
    source.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_batches([], schema=NORMALIZED_MBO_SCHEMA), source)
    builder = importlib.import_module("DestinyResearch.data.derived.build_trades")
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.0", "a" * 40))
    return _notebook(), {}, tmp_path, shown


def test_reference_notebook_is_clean_and_local_copy_ignored():
    notebook = _notebook()
    assert len({c.id for c in notebook.cells}) == len(notebook.cells)
    for cell in notebook.cells:
        if cell.cell_type == "code":
            assert cell.execution_count is None and not cell.outputs
            compile(cell.source, f"{NOTEBOOK.name}:{cell.id}", "exec")
    ignore = (REPO / ".gitignore").read_text().splitlines()
    assert "/notebooks/data_management.local.ipynb" in ignore
    assert "/data/audits/" in ignore


def test_run_all_twice_never_prompts_or_executes(local_notebook, monkeypatch):
    notebook, ns, root, shown = local_notebook
    before = _snapshot(root)

    def forbidden(*args, **kwargs):
        raise AssertionError("Run All must not request approval or execute generation")

    monkeypatch.setattr(builtins, "input", forbidden)
    monkeypatch.setattr(dr, "execute_trades_plan", forbidden)
    monkeypatch.setattr(dr, "execute_ohlcv_plan", forbidden)
    monkeypatch.setattr(dr, "plan_ohlcv", forbidden)
    monkeypatch.setattr(dr, "execute_mbpn_plan", forbidden)
    monkeypatch.setattr(dr, "plan_mbpn", forbidden)
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", forbidden)
    _run_all(notebook, ns)
    first_id = ns["plan"].plan_id
    _run_all(notebook, ns)
    assert ns["plan"].plan_id != first_id
    assert ns["plan"].partitions["action"].to_pylist() == ["BUILD"]
    assert ns["generation_report"] is None
    assert callable(ns["run_approved_plan"])
    assert ns["ohlcv_plan"] is None and ns["ohlcv_report"] is None
    assert callable(ns["run_approved_ohlcv_plan"])
    assert ns["mbpn_plan"] is None and ns["mbpn_report"] is None
    assert callable(ns["run_approved_mbpn_plan"])
    assert not (root / "reconstructed").exists()
    assert _snapshot(root) == before
    assert not (root / "derived").exists() and not (root / "audits").exists()
    assert all(len(frame) <= 100 for frame in shown)


def test_wrong_confirmation_does_not_consume_or_execute(local_notebook, monkeypatch):
    notebook, ns, root, _ = local_notebook
    _run_all(notebook, ns)
    plan = ns["plan"]
    monkeypatch.setattr(builtins, "input", lambda prompt: "wrong")

    def forbidden(*args, **kwargs):
        raise AssertionError("Wrong confirmation must not execute")

    monkeypatch.setattr(dr, "execute_trades_plan", forbidden)
    with pytest.raises(ValueError, match="Confirmation"):
        ns["run_approved_plan"]()
    assert ns["plan"] is plan and ns["generation_report"] is None
    assert not (root / "derived").exists()


@pytest.mark.parametrize("scope", ["blocked", "empty"])
def test_nonexecutable_plan_does_not_prompt(local_notebook, monkeypatch, scope):
    notebook, ns, root, _ = local_notebook
    _run_all(notebook, ns)
    if scope == "blocked":
        ns["generation_config"] = dict(contracts=[CONTRACT], date="20251002")
    else:
        ns["generation_config"] = dict(products=["NIY"])
    _run_cell(notebook, ns, "generation-plan")
    assert not ns["plan"].executable

    def forbidden(*args, **kwargs):
        raise AssertionError("A blocked plan must not request approval")

    monkeypatch.setattr(builtins, "input", forbidden)
    with pytest.raises(RuntimeError, match="No executable plan"):
        ns["run_approved_plan"]()
    assert not (root / "audits").exists()


def test_manual_approval_real_synthetic_run_and_report(local_notebook, monkeypatch):
    notebook, ns, root, shown = local_notebook
    _run_all(notebook, ns)
    approved = ns["plan"]
    monkeypatch.setattr(builtins, "input", lambda prompt: approved.plan_id)
    result = ns["run_approved_plan"]()
    assert ns["plan"] is None and ns["generation_report"] is result
    assert result.status == "COMPLETED" and result.summary["published"] == 1
    assert partition_path("trades", CONTRACT, DAY, root).is_file()
    assert (result.report_dir / "summary.json").is_file()
    _run_cell(notebook, ns, "generation-report")
    assert result.summary in [obj for obj in shown if isinstance(obj, dict)]
    with pytest.raises(RuntimeError, match="No executable plan"):
        ns["run_approved_plan"]()
    _run_all(notebook, ns)
    assert ns["plan"].partitions["action"].to_pylist() == ["SKIP"]
    assert ns["generation_report"] is None
    assert len(list((root / "audits" / "generation" / "trades").iterdir())) == 1


def test_execution_failure_consumes_plan(local_notebook, monkeypatch):
    notebook, ns, root, _ = local_notebook
    _run_all(notebook, ns)
    approved = ns["plan"]
    monkeypatch.setattr(builtins, "input", lambda prompt: approved.plan_id)

    def fail(*args, **kwargs):
        raise RuntimeError("injected executor refusal")

    monkeypatch.setattr(dr, "execute_trades_plan", fail)
    with pytest.raises(RuntimeError, match="executor refusal"):
        ns["run_approved_plan"]()
    assert ns["plan"] is None and ns["generation_report"] is None
    with pytest.raises(RuntimeError, match="No executable plan"):
        ns["run_approved_plan"]()


def test_failed_replanning_clears_previous_plan(local_notebook):
    notebook, ns, root, _ = local_notebook
    _run_all(notebook, ns)
    ns["generation_config"] = dict(all_products=True, products=["ES"])
    with pytest.raises(ValueError):
        _run_cell(notebook, ns, "generation-plan")
    assert ns["plan"] is None and ns["generation_report"] is None
    with pytest.raises(RuntimeError, match="No executable plan"):
        ns["run_approved_plan"]()


def test_ohlcv_manual_approval_consumes_plan(local_notebook, monkeypatch):
    from test_ohlcv_freshness import tape, DAY as UTC_DAY, D
    notebook, ns, root, _ = local_notebook
    tape(root, UTC_DAY, [D])
    builder = importlib.import_module("DestinyResearch.data.derived.build_ohlcv")
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.1", "b"*40))
    _run_all(notebook, ns)
    assert ns["ohlcv_plan"] is None
    ns["OHLCV_ENABLE_PLANNING"] = True
    ns["ohlcv_config"] = dict(contracts=[CONTRACT], date=UTC_DAY, intervals=["1m"])
    _run_cell(notebook, ns, "ohlcv-plan")
    approved = ns["ohlcv_plan"]
    assert approved.executable
    assert not (root/"audits").exists()
    monkeypatch.setattr(builtins, "input", lambda prompt: "wrong")
    with pytest.raises(ValueError, match="Confirmation"):
        ns["run_approved_ohlcv_plan"]()
    assert ns["ohlcv_plan"] is approved and ns["ohlcv_report"] is None
    monkeypatch.setattr(builtins, "input", lambda prompt: approved.plan_id)
    report = ns["run_approved_ohlcv_plan"]()
    assert report.status == "COMPLETED"
    assert report.summary["published"] == 1
    assert ns["ohlcv_plan"] is None and ns["ohlcv_report"] is report
    _run_cell(notebook, ns, "ohlcv-report")
    with pytest.raises(RuntimeError, match="No executable OHLCV plan"):
        ns["run_approved_ohlcv_plan"]()
    _run_all(notebook, ns)
    assert ns["ohlcv_plan"] is None and ns["ohlcv_report"] is None
    assert len(list((root/"audits"/"generation"/"ohlcv").iterdir())) == 1


def _enable_mbpn(notebook, ns, *, depths=(5, 10), **scope):
    ns["MBPN_ENABLE_PLANNING"] = True
    ns["mbpn_config"] = dict(contracts=[CONTRACT], date=DAY, depths=list(depths),
                             batch_size=2, **scope)
    _run_cell(notebook, ns, "mbpn-plan")


def test_mbpn_manual_approval_and_report(local_notebook, monkeypatch):
    notebook, ns, root, shown = local_notebook
    builder = importlib.import_module("DestinyResearch.data.derived.build_mbpn")
    monkeypatch.setattr(builder, "_identity", lambda: GeneratorIdentity("1.0.0", "a"*40))
    _run_all(notebook, ns)
    before = _snapshot(root)
    _enable_mbpn(notebook, ns)
    approved = ns["mbpn_plan"]
    assert approved.executable
    assert approved.partitions["action"].to_pylist() == ["BUILD", "BUILD"]
    assert _snapshot(root) == before
    assert not (root / "audits").exists()

    monkeypatch.setattr(builtins, "input", lambda prompt: "wrong")
    with pytest.raises(ValueError, match="Confirmation"):
        ns["run_approved_mbpn_plan"]()
    assert ns["mbpn_plan"] is approved and ns["mbpn_report"] is None
    assert _snapshot(root) == before
    monkeypatch.setattr(builtins, "input", lambda prompt: approved.plan_id)
    result = ns["run_approved_mbpn_plan"]()
    assert result.status == "COMPLETED" and result.summary["published"] == 2
    assert ns["mbpn_plan"] is None and ns["mbpn_report"] is result
    assert dr.mbpn_partition_path(CONTRACT, DAY, 5, root).is_file()
    assert dr.mbpn_partition_path(CONTRACT, DAY, 10, root).is_file()
    assert not dr.mbpn_partition_path(CONTRACT, DAY, 1, root).exists()
    assert not partition_path("mbp1", CONTRACT, DAY, root).exists()
    _run_cell(notebook, ns, "mbpn-report")
    assert result.summary in [obj for obj in shown if isinstance(obj, dict)]
    assert result.report_dir.joinpath("summary.json").is_file()
    with pytest.raises(RuntimeError, match="No executable MBP-N"):
        ns["run_approved_mbpn_plan"]()

    # A default Run All resets approvals and results without touching files.
    before = _snapshot(root)
    _run_all(notebook, ns)
    assert ns["mbpn_plan"] is None and ns["mbpn_report"] is None
    assert _snapshot(root) == before
    assert not ns["MBPN_ENABLE_PLANNING"]
    _enable_mbpn(notebook, ns, mode="stale")
    assert ns["mbpn_plan"].partitions["action"].to_pylist() == ["SKIP", "SKIP"]


def test_mbpn_replanning_failure_and_disable_invalidate_approval(local_notebook):
    notebook, ns, root, _ = local_notebook
    _run_all(notebook, ns)
    _enable_mbpn(notebook, ns)
    assert ns["mbpn_plan"].executable
    ns["mbpn_config"]["depths"] = [2]
    with pytest.raises(ValueError):
        _run_cell(notebook, ns, "mbpn-plan")
    assert ns["mbpn_plan"] is None and ns["mbpn_report"] is None
    _enable_mbpn(notebook, ns)
    ns["MBPN_ENABLE_PLANNING"] = False
    _run_cell(notebook, ns, "mbpn-plan")
    assert ns["mbpn_plan"] is None and ns["mbpn_report"] is None
    assert not (root / "audits").exists()


@pytest.mark.parametrize("kind", ["blocked", "empty", "verify"])
def test_mbpn_nonexecutable_plan_never_prompts(local_notebook, monkeypatch, kind):
    notebook, ns, root, _ = local_notebook
    _run_all(notebook, ns)
    ns["MBPN_ENABLE_PLANNING"] = True
    if kind == "blocked":
        ns["mbpn_config"] = dict(contracts=[CONTRACT], date="20251002", depths=[5])
    elif kind == "empty":
        ns["mbpn_config"] = dict(products=["NIY"], depths=[5])
    else:
        builder = importlib.import_module("DestinyResearch.data.derived.build_mbpn")
        monkeypatch.setattr(builder, "_identity", lambda: GeneratorIdentity("1.0.0", "a"*40))
        builder.build_mbpn_partition(CONTRACT, DAY, 5, data_root=root)
        ns["mbpn_config"] = dict(contracts=[CONTRACT], date=DAY, depths=[5],
                                 mode="stale", verification="quick")
    _run_cell(notebook, ns, "mbpn-plan")
    assert not ns["mbpn_plan"].executable
    def forbidden(*args, **kwargs):
        raise AssertionError("Nonexecutable MBP-N plan must not prompt or execute")
    monkeypatch.setattr(builtins, "input", forbidden)
    monkeypatch.setattr(dr, "execute_mbpn_plan", forbidden)
    with pytest.raises(RuntimeError, match="No executable MBP-N"):
        ns["run_approved_mbpn_plan"]()
    assert not (root / "audits").exists()


def test_mbpn_executor_refusal_consumes_plan(local_notebook, monkeypatch):
    notebook, ns, root, _ = local_notebook
    _run_all(notebook, ns)
    _enable_mbpn(notebook, ns)
    approved = ns["mbpn_plan"]
    monkeypatch.setattr(builtins, "input", lambda prompt: approved.plan_id)
    def refuse(*args, **kwargs):
        raise RuntimeError("injected MBP-N executor refusal")
    monkeypatch.setattr(dr, "execute_mbpn_plan", refuse)
    with pytest.raises(RuntimeError, match="executor refusal"):
        ns["run_approved_mbpn_plan"]()
    assert ns["mbpn_plan"] is None and ns["mbpn_report"] is None
    assert not (root / "reconstructed").exists()
