"""RD.3.C.1 selection and exact projected day counts; temporary roots only."""
import sys
from pathlib import Path

from test_ohlcv_freshness import tape, CONTRACT, DAY, NEXT, D, N

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"validation"))
from diagnose_ohlcv_corpus import diagnose


def snapshot(root):
    return {p.relative_to(root): (p.read_bytes(), p.stat().st_mtime_ns)
            for p in root.rglob("*") if p.is_file()}


def test_read_only_selection_includes_far_tape_and_empty_anchor(tmp_path):
    tape(tmp_path, DAY, [D, D+1])
    tape(tmp_path, "2025-11-15", [D-1, D+2])
    tape(tmp_path, NEXT, [])
    before = snapshot(tmp_path)
    report = diagnose(tmp_path, baselines=((CONTRACT, DAY, 2),), batch_size=1)
    assert report["status"] == "PASS", report.get("error")
    assert report["corpus"]["prints"] == 4
    assert report["corpus"]["expected_utc_keys"] == 4
    rows = {r["utc_date"]: r for r in report["canaries"]}
    assert rows[DAY]["target_prints"] == 3
    assert rows[DAY]["dependency_count"] == 2
    assert rows[DAY]["contributing_tapes"] == 2
    assert rows["2025-09-30"]["target_prints"] == 1
    assert report["by_product"]["ES"]["anchor_only_keys"] == 2
    assert report["by_product"]["ES"]["max_abs_offset_days"] == 46
    assert not (tmp_path/"audits").exists()
    assert snapshot(tmp_path) == before


def test_baseline_empty_and_mismatch(tmp_path):
    tape(tmp_path, DAY, [])
    good = diagnose(tmp_path, baselines=((CONTRACT, DAY, 0),))
    assert good["status"] == "PASS", good.get("error")
    assert good["canaries"][0]["target_prints"] == 0
    assert all(r["status"] == "NOT_OBSERVED" for r in good["stress_selection"])
    bad = diagnose(tmp_path, baselines=((CONTRACT, DAY, 1),))
    assert bad["status"] == "FAIL" and "row count changed" in bad["error"]
    assert "canaries" not in bad


def test_invalid_or_missing_baseline_blocks_report(tmp_path):
    path = tape(tmp_path, DAY, [D])
    missing = diagnose(tmp_path, baselines=((CONTRACT, NEXT, 0),))
    assert missing["status"] == "FAIL" and "Missing RD.5.C baseline" in missing["error"]
    path.write_bytes(b"invalid")
    bad = diagnose(tmp_path, baselines=((CONTRACT, DAY, 1),))
    assert bad["status"] == "FAIL" and bad["issues"]
    assert not (tmp_path/"audits").exists()
