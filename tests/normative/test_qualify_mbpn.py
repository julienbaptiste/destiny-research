"""RD.2.C qualification tooling self-tests; no real market-data dependency."""
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "validation"))

import qualify_mbpn as q
import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived import build_mbpn as builder
from DestinyResearch.data.paths import partition_path
from reconstruction.build_mbp1 import reconstruct_day
from test_diagnose_mbpn_inputs import CONTRACT, DAY, event, write_mbo
from test_mbpn_core import deep_events
from test_mbpn_freshness import rewrite


IDENTITY = GeneratorIdentity("1.0.0", "a"*40)


@pytest.fixture
def dataset(tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "_identity", lambda: IDENTITY)
    source = write_mbo(tmp_path, deep_events())
    legacy = partition_path("mbp1", CONTRACT, DAY, tmp_path)
    reconstruct_day(source, legacy, "ES", CONTRACT)
    return source, legacy


def run(root, generate=False, approve=lambda token: token):
    return q.qualify(root, ((CONTRACT, DAY),), generate=generate,
                     batch_size=3, sample_width=64, approve=approve,
                     identity=lambda: IDENTITY, goldens={})


def test_campaign_build_and_read_only_verification(tmp_path, dataset):
    before = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in dataset}
    report = run(tmp_path, generate=True)
    assert report["status"] == "PASS", report.get("error")
    assert report["qualified_partitions"] == 1
    assert report["approval"]["accepted"]
    assert report["runs"][0]["summary"]["published"] == 3
    assert report["freshness"][0]["actions"] == ["SKIP"]*3
    row = report["qualification"][0]
    assert row["parity"] == dict(legacy_l1=3, cross_depth=2, exact_rows=row["snapshots"])
    assert row["oracle"]["checked"] == row["snapshots"]
    assert row["oracle"]["occupied_rank_10"]["bid"] > 0
    assert len(row["oracle"]["sampled_books"]) == 2
    assert row["oracle"]["prefix_replayed"]
    assert set(row["outputs"]) == {"1", "5", "10"}
    assert before == {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in dataset}
    frozen = {p: (p.read_bytes(), p.stat().st_mtime_ns)
              for p in tmp_path.rglob("*") if p.is_file()}
    repeat = run(tmp_path)
    assert repeat["status"] == "PASS", repeat.get("error")
    assert repeat["runs"] == [] and repeat["approval"] is None
    assert frozen == {p: (p.read_bytes(), p.stat().st_mtime_ns)
                      for p in tmp_path.rglob("*") if p.is_file()}


def test_wrong_campaign_approval_never_writes(tmp_path, dataset):
    report = run(tmp_path, generate=True, approve=lambda token: "wrong")
    assert report["status"] == "FAIL" and not report["approval"]["accepted"]
    assert "approval refused" in report["error"]
    assert not (tmp_path/"audits").exists()
    assert not (tmp_path/"reconstructed"/"depth=1").exists()


def test_read_only_missing_output_fails(tmp_path, dataset):
    report = run(tmp_path)
    assert report["status"] == "FAIL"
    assert not (tmp_path/"audits").exists()
    assert not (tmp_path/"reconstructed"/"depth=1").exists()


def test_deep_corruption_not_visible_to_l1_is_detected_by_oracle(tmp_path, dataset):
    assert run(tmp_path, generate=True)["status"] == "PASS"
    target = dr.mbpn_partition_path(CONTRACT, DAY, 10, tmp_path)
    def edit(rows):
        row = next(r for r in rows if r["bid_sz_09"] is not None)
        row["bid_sz_09"] += 1
    rewrite(target, edit_rows=edit, depth=10)
    report = run(tmp_path)
    assert report["status"] == "FAIL"
    assert "Oracle mismatch" in report["error"] and "bid_sz_09" in report["error"]
    # A generation retry must not silently overwrite an invalid existing file.
    before = target.read_bytes()
    retry = run(tmp_path, generate=True)
    assert retry["status"] == "FAIL"
    assert retry["approval"] is None
    assert target.read_bytes() == before


def test_cross_depth_provenance_corruption_detected(tmp_path, dataset):
    assert run(tmp_path, generate=True)["status"] == "PASS"
    target = dr.mbpn_partition_path(CONTRACT, DAY, 5, tmp_path)
    def edit(rows):
        rows[0]["group_norm_flags"] = 1
    rewrite(target, edit_rows=edit)
    report = run(tmp_path)
    assert report["status"] == "FAIL"
    assert "10 -> 5" in report["error"] and "group_norm_flags" in report["error"]


def test_legacy_mismatch_is_not_repaired(tmp_path, dataset):
    assert run(tmp_path, generate=True)["status"] == "PASS"
    _, legacy = dataset
    with pq.ParquetFile(legacy) as reader:
        table = reader.read()
    field = table.schema.field("bid_sz_00")
    i = table.schema.get_field_index(field.name)
    values = table.column(i).to_pylist()
    values[0] += 1
    pq.write_table(table.set_column(i, field, pa.array(values, type=field.type)), legacy)
    before = legacy.read_bytes()
    report = run(tmp_path)
    assert report["status"] == "FAIL"
    assert "legacy -> 1" in report["error"]
    assert legacy.read_bytes() == before


@pytest.mark.parametrize("events", [[], [event("CLEAR", oid=0, side="NONE", price=0, size=0)]])
def test_empty_and_clear_only_canaries(tmp_path, monkeypatch, events):
    monkeypatch.setattr(builder, "_identity", lambda: IDENTITY)
    source = write_mbo(tmp_path, events)
    legacy = partition_path("mbp1", CONTRACT, DAY, tmp_path)
    reconstruct_day(source, legacy, "ES", CONTRACT)
    report = run(tmp_path, generate=True)
    assert report["status"] == "PASS", report.get("error")
    assert report["snapshots_per_depth"] == len(events)
    assert report["oracle_samples"] == len(events)


def test_golden_semantic_fallback_and_mismatch(tmp_path, dataset):
    source, _ = dataset
    expected = q.semantic_parquet_fingerprint(source, batch_size=3)
    fp = q._fingerprint(tmp_path, source)
    assert q.check_golden(source, fp, expected)["method"] == "PHYSICAL_SHA256"
    # Simulate different physical packaging of the same logical reference.
    expected["file_sha256"] = "0"*64
    assert q.check_golden(source, fp, expected)["method"] == "SEMANTIC_SHA256"
    expected["semantic_sha256"] = "f"*64
    with pytest.raises(ValueError, match="semantic mismatch"):
        q.check_golden(source, fp, expected)


def test_default_scope_matches_audit_and_all_corrected_goldens():
    assert len(q.CANARIES) == len(set(q.CANARIES)) == 14
    assert len(q.PILOT) == 3
    index = q.golden_index()
    assert len(index) == 12
    assert {(c, d) for c, d, _ in index} <= set(q.CANARIES)
