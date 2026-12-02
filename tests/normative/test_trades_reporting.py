"""Run report format, exact aggregation, and persistent audit artifacts."""
import json
import importlib

import pyarrow as pa
import pyarrow.parquet as pq

import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived.reporting import summarize
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


def test_exact_summary_ignores_nonpublished_rows_and_uses_max_rss():
    n = (1 << 64) - 1
    base = dict(outcome="PUBLISHED", source_row_count=n, trade_count=n,
                trade_volume=n, source_size_bytes=100, output_size_bytes=25,
                quality_counters_json='{"side.BID.count": 5}', fingerprint_seconds=1.0,
                extraction_write_seconds=2.0, validation_seconds=3.0,
                build_elapsed_seconds=7.0)
    rows = [dict(base, peak_rss_bytes=100), dict(base, peak_rss_bytes=200),
            dict(outcome="SKIPPED"), dict(outcome="FAILED"), dict(outcome="NOT_RUN")]
    summary = summarize(rows, elapsed_seconds=20)
    assert summary["trade_volume"] == n * 2
    assert summary["peak_rss_bytes"] == 200
    assert summary["quality_counters"] == {"side.BID.count": 10}
    assert summary["storage_reduction_factor"] == 4
    assert summary["processed"] == 4 and summary["published"] == 2
    assert summary["metrics_complete"]


def test_known_publication_with_missing_metrics_is_not_failed():
    summary = summarize([dict(outcome="PUBLISHED")], elapsed_seconds=1)
    assert summary["published"] == 1 and summary["failed"] == 0
    assert summary["published_with_metrics"] == 0 and not summary["metrics_complete"]
    assert summary["source_events_per_second"] is None


def test_report_artifacts_match_returned_run(tmp_path, monkeypatch):
    builder = importlib.import_module("DestinyResearch.data.derived.build_trades")
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.0", "a" * 40))
    source = partition_path("mbo", "ESZ25", "20251001", tmp_path)
    source.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_batches([], schema=NORMALIZED_MBO_SCHEMA), source)
    plan = dr.plan_trades(all_products=True, data_root=tmp_path)
    report = dr.execute_trades_plan(plan, confirm_plan_id=plan.plan_id, progress=False)
    directory = report.report_dir
    assert directory.parent == tmp_path / "audits" / "generation" / "trades"
    assert {p.name for p in directory.iterdir()} == {
        "plan.parquet", "plan_issues.parquet", "run.json", "events.jsonl",
        "partitions.parquet", "summary.json",
    }
    # ParquetFile avoids Hive path inference for these metadata artifacts.
    with pq.ParquetFile(directory / "plan.parquet") as reader:
        assert reader.read().to_pylist() == plan.partitions.to_pylist()
    with pq.ParquetFile(directory / "partitions.parquet") as reader:
        assert reader.read().to_pylist() == report.partitions.to_pylist()
    initial = json.loads((directory / "run.json").read_text())
    assert initial["plan_id"] == plan.plan_id
    assert initial["generator"]["git_commit"] == "a" * 40
    assert initial["workers"] == 1
    events = [json.loads(line) for line in (directory / "events.jsonl").read_text().splitlines()]
    assert [e["event"] for e in events] == ["START", "OUTCOME"]
    assert events[1]["outcome"] == "PUBLISHED"
    assert json.loads((directory / "summary.json").read_text()) == report.summary
    assert report.failures.num_rows == 0
    assert not list(tmp_path.rglob("*.tmp"))
