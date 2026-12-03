"""Exact workload and unique-population accounting across OHLCV intervals."""
import json

import pytest

from DestinyResearch.data.derived.ohlcv_reporting import summarize_ohlcv
from test_ohlcv_api import generate
from test_ohlcv_freshness import tape, DAY, D, CONTRACT


def record(interval, n, *, day=DAY, **changes):
    pair = {"count": n, "volume": n}
    zero = {"count": 0, "volume": 0}
    stats = dict(scanned=pair, target=pair, eligible=pair, excluded=zero,
                 late=zero, by_reason=[["snapshot", zero]], n_unreliable_ts_recv=0)
    return dict(product="ES", contract=CONTRACT, utc_date=day, interval=interval,
                outcome="PUBLISHED", statistics_json=json.dumps(stats),
                dependency_manifest_json=json.dumps([
                    dict(path="tape.parquet", sha256="a"*64, row_count=n, size_bytes=100)]),
                bar_count=1, input_size_bytes=100, output_size_bytes=20,
                fingerprint_seconds=1., aggregation_seconds=2., write_seconds=1.,
                validation_seconds=3., build_elapsed_seconds=7., peak_rss_bytes=200) | changes


def test_exact_totals_and_deduplicated_revisions():
    n = 2**64-1
    summary = summarize_ohlcv([record("1s", n), record("1m", n, peak_rss_bytes=400),
                              dict(record("1d", n), outcome="FAILED")], elapsed_seconds=20)
    assert summary["population"]["scanned"]["count"] == 2*n
    assert summary["population"]["eligible"]["volume"] == 2*n
    assert summary["unique_tape_rows"] == n
    assert summary["unique_target_population"]["eligible"]["count"] == n
    assert summary["unique_tape_bytes"] == 100
    assert summary["unique_tape_revisions"] == summary["unique_target_days"] == 1
    assert summary["bar_count"] == 2 and summary["input_size_bytes"] == 200
    assert summary["peak_rss_bytes"] == 400
    assert summary["bars_per_second"] == .1
    assert summary["by_interval"]["1d"]["failed"] == 1
    assert summary["by_contract"][CONTRACT]["published"] == 2
    assert summary["metrics_complete"]


def test_partial_metrics_and_population_disagreement():
    missing = dict(record("1m", 1), statistics_json=None)
    summary = summarize_ohlcv([record("1s", 1), missing], elapsed_seconds=1)
    assert summary["published"] == 2 and summary["failed"] == 0
    assert not summary["metrics_complete"] and summary["unique_tape_rows"] is None
    assert summary["bars_per_second"] is None
    other = record("1m", 2)
    summary = summarize_ohlcv([record("1s", 1), other], elapsed_seconds=1)
    assert not summary["unique_population_consistent"]
    assert summary["unique_target_population"] is None


def test_persistent_real_report(tmp_path, monkeypatch):
    from DestinyResearch.data.common.lineage import GeneratorIdentity
    from DestinyResearch.data.derived import build_ohlcv as builder
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.1", "a"*40))
    tape(tmp_path, DAY, [D, D+1])
    report = generate(tmp_path)
    assert report.summary["published"] == 3
    assert report.summary["population"]["scanned"]["count"] == 6
    assert report.summary["unique_tape_rows"] == 2
    assert report.summary["unique_target_population"]["eligible"]["count"] == 2
    assert report.summary["bar_count"] == 3
    assert json.loads((report.report_dir/"summary.json").read_text()) == report.summary
    assert report.summary["by_product"]["ES"]["published"] == 3
