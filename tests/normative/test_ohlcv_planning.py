"""Normative OHLCV planning matrix and read-only coverage fixtures."""
from datetime import date
from pathlib import Path

import pytest

from DestinyResearch.data.derived.ohlcv_freshness import OHLCVInspection
from DestinyResearch.data.derived.ohlcv_planning import plan_ohlcv, planned_ohlcv_action
from test_ohlcv_freshness import CONTRACT, DAY, NEXT, D, N, tape


@pytest.mark.parametrize("mode,index", [("missing", 0), ("stale", 1), ("force", 2)])
@pytest.mark.parametrize("status,expected", [
    ("UP_TO_DATE", ("SKIP", "SKIP", "REBUILD")),
    ("UNVERIFIED", ("SKIP", "VERIFY", "REBUILD")),
    ("MISSING", ("BUILD", "BUILD", "BUILD")),
    ("STALE", ("REPORT", "REBUILD", "REBUILD")),
    ("INVALID", ("REPORT", "REBUILD", "REBUILD")),
    ("SOURCE_MISSING", ("BLOCK", "BLOCK", "BLOCK")),
])
def test_action_matrix(mode, index, status, expected):
    observation = OHLCVInspection(CONTRACT, date.fromisoformat(DAY), "1s", Path("destination"),
                                  source_status="HASH_VERIFIED", freshness=status)
    assert planned_ohlcv_action(mode, observation) == expected[index]


@pytest.mark.parametrize("mode", ["missing", "stale", "force"])
def test_blocked_source_has_priority(mode):
    observation = OHLCVInspection(CONTRACT, date.fromisoformat(DAY), "1s", Path("destination"),
                                  source_status="INVALID", freshness="MISSING", blocked=True)
    assert planned_ohlcv_action(mode, observation) == "BLOCK"


def test_scope_is_target_date_not_physical_source_date(tmp_path):
    a = tape(tmp_path, "2025-09-20", [D-1, D+1, D+10*N])
    b = tape(tmp_path, NEXT, [D+2, D+N])
    before = {p: p.read_bytes() for p in (a, b)}
    plan = plan_ohlcv(contracts=[CONTRACT], date=DAY, intervals=["60s", "1s", "1d"],
                      data_root=tmp_path)
    assert plan.executable and plan.discovery_complete
    assert plan.intervals == ("1s", "1m", "1d")
    assert len(plan.plan_id) == 64
    for row in plan.partitions.to_pylist():
        assert row["utc_date"] == DAY
        assert row["source_dates"] == ["2025-09-20", NEXT]
        assert row["source_count"] == 2
        assert row["action"] == "BUILD"
    assert not (tmp_path/"audits").exists()
    assert not (tmp_path/"derived"/"ohlcv").exists()
    assert {p: p.read_bytes() for p in (a, b)} == before


def test_sparse_expected_dates_and_unknown_target(tmp_path):
    tape(tmp_path, DAY, [D, D+10*N])
    plan = plan_ohlcv(contracts=[CONTRACT], intervals=["1d"], data_root=tmp_path)
    assert plan.partitions["utc_date"].to_pylist() == [DAY, "2025-10-11"]
    unknown = plan_ohlcv(contracts=[CONTRACT], date=NEXT, intervals=["1d"], data_root=tmp_path)
    assert unknown.partitions["action"].to_pylist() == ["BLOCK"]
    assert unknown.partitions["reason_code"].to_pylist() == ["NO_EXPECTED_TARGET"]
    assert not unknown.executable
    assert not (tmp_path/"audits").exists()


@pytest.mark.parametrize("kwargs", [
    {"intervals": []}, {"intervals": "1m"}, {"intervals": ["1m", "60s"]},
    {"intervals": [7]}, {"intervals": [True]}, {"intervals": ["1s"], "mode": "bad"},
    {"intervals": ["1s"], "verification": "bad"}, {"intervals": ["1s"], "batch_size": 0},
])
def test_invalid_plan_arguments(tmp_path, kwargs):
    with pytest.raises((ValueError, TypeError)):
        plan_ohlcv(contracts=[CONTRACT], data_root=tmp_path, **kwargs)
    assert not list(tmp_path.iterdir())


def test_unresolved_source_without_known_dates_blocks_product_scope(tmp_path):
    path = tape(tmp_path, DAY, [D])
    path.write_bytes(b"bad tape")
    plan = plan_ohlcv(products=["ES"], intervals=["1s"], data_root=tmp_path)
    assert not plan.executable and not plan.discovery_complete
    assert "SOURCE_INVALID" in plan.issues["code"].to_pylist()
    assert not (tmp_path/"audits").exists()
