"""Causal selection fixtures on canonical MBO; no external data required."""
from datetime import date, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.liquidity import physical_labels, SelectionUnavailable
from DestinyResearch.data.paths import partition_path
from DestinyResearch.data.roll import _expiry_guard
from ingestion.calendars import historical_calendar
from ingestion.research_windows import research_intervals


def _write(root, contract, label, events):
    """Minimal projected schema; events are (receive_ns, size, action, flags)."""
    path = partition_path("mbo", contract, label, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({
        "ts_recv": pa.array([r[0] for r in events], type=pa.uint64()),
        "size": pa.array([r[1] for r in events], type=pa.uint32()),
        "action": pa.array([r[2] for r in events], type=pa.string()),
        "flags": pa.array([r[3] for r in events], type=pa.uint8()),
    }), path)
    return path


def test_metric_and_future_invariance(tmp_path):
    ref, target = date(2025, 10, 2), date(2025, 10, 3)
    interval, = research_intervals("ES", ref, "us")
    lo, hi = interval.start_ns, interval.end_ns
    _write(tmp_path, "ESZ25", ref, [
        (lo - 1, 999, "TRADE", 128), (lo, 100, "TRADE", 128),
        (lo + 1, 999, "FILL", 128), (lo + 2, 999, "TRADE", 160),
        (lo + 3, 999, "TRADE", 136), (hi, 999, "TRADE", 128),
    ])
    _write(tmp_path, "ESH26", ref, [(lo + n, 2, "TRADE", 128) for n in range(3)])
    _write(tmp_path, "ES_CAL_Z25H26", ref, [(lo, 999999, "TRADE", 128)])
    table = dr.get_contract_liquidity("ES", ref, data_root=tmp_path)
    assert {r["contract"]: (r["volume"], r["n_trades"]) for r in table.to_pylist()} == {
        "ESZ25": (100, 1), "ESH26": (6, 3),
    }
    args = dict(data_root=tmp_path)
    assert dr.get_front_contract("ES", target, **args) == "ESZ25"
    assert dr.get_front_contract("ES", target, metric="n_trades", **args) == "ESH26"
    # No target files needed. Add an enormous future winner and overwrite it.
    start, = research_intervals("ES", target, "us")
    _write(tmp_path, "ESM26", target, [(start.start_ns, 2**32-1, "TRADE", 128)])
    _write(tmp_path, "ESH26", target, [(start.start_ns, 2**32-1, "TRADE", 128)])
    assert dr.get_front_contract("ES", target, **args) == "ESZ25"
    row, = dr.get_roll_schedule("ES", target, target, **args).to_pylist()
    assert row["reference_date"] == ref
    assert row["reference_end_ts"] == hi < row["decision_ts"] == row["effective_ts"]
    assert row["reference_volume"] == 100
    assert row["is_roll"] is None


def test_independent_argmax_can_roll_back_and_ties(tmp_path):
    first = date(2025, 10, 1)
    for offset, volumes in enumerate([(10, 10), (1, 20), (30, 1)]):
        day = first + timedelta(days=offset)
        interval, = research_intervals("ES", day, "us")
        for contract, volume in zip(("ESZ25", "ESH26"), volumes):
            _write(tmp_path, contract, day, [(interval.start_ns, volume, "TRADE", 128)])
    rows = dr.get_roll_schedule("ES", "2025-10-02", "2025-10-06", data_root=tmp_path).to_pylist()
    assert [r["status"] for r in rows] == ["selected", "selected", "closed", "closed", "selected"]
    selected = [r for r in rows if r["status"] == "selected"]
    assert [r["contract"] for r in selected] == ["ESZ25", "ESH26", "ESZ25"]
    assert [r["is_roll"] for r in selected] == [None, True, True]


def test_exchange_reference_reads_sunday_and_monday(tmp_path):
    ref, target = date(2025, 10, 6), date(2025, 10, 7)
    interval, = historical_calendar("ES").session_intervals(ref)
    sunday = ref - timedelta(days=1)
    assert physical_labels("ES", (interval,)) == (sunday, ref)
    window, = research_intervals("ES", ref, "us")
    for contract, before, during in (("ESZ25", 100, 1), ("ESH26", 1, 10)):
        _write(tmp_path, contract, sunday, [(interval.start_ns, before, "TRADE", 128)])
        _write(tmp_path, contract, ref, [(window.start_ns, during, "TRADE", 128)])
    assert dr.get_front_contract("ES", target, data_root=tmp_path) == "ESH26"
    assert dr.get_front_contract("ES", target, reference="exchange", data_root=tmp_path) == "ESZ25"
    partition_path("mbo", "ESH26", sunday, tmp_path).unlink()
    with pytest.raises(SelectionUnavailable, match="Incomplete reference universe"):
        dr.get_front_contract("ES", target, reference="exchange", data_root=tmp_path)


def test_hkex_previous_evening_and_holiday(tmp_path):
    ref = date(2026, 2, 16)
    friday = date(2026, 2, 13)
    cal = historical_calendar("HSI")
    evening, morning = cal.session_intervals(ref)
    assert physical_labels("HSI", (evening, morning)) == (friday, ref)
    # Friday file includes Friday daytime as well as Monday's incoming evening.
    fri_am = cal.session_intervals(friday)[-2]
    for contract, evening_size, day_size in (("HSIG26", 30, 1), ("HSIH26", 1, 10)):
        _write(tmp_path, contract, friday, [(fri_am.start_ns, 999999, "TRADE", 128),
                                           (evening.start_ns, evening_size, "TRADE", 128)])
        _write(tmp_path, contract, ref, [(morning.start_ns, day_size, "TRADE", 128)])
    target = date(2026, 2, 20)
    assert dr.get_front_contract("HSI", target, data_root=tmp_path) == "HSIH26"
    assert dr.get_front_contract("HSI", target, reference="exchange", data_root=tmp_path) == "HSIG26"
    row, = dr.get_roll_schedule("HSI", target, target, data_root=tmp_path).to_pylist()
    assert row["reference_date"] == ref


def test_missing_reference_unknown_date_and_no_liquidity(tmp_path):
    day = date(2025, 10, 2)
    interval, = research_intervals("ES", day, "us")
    _write(tmp_path, "ESZ25", day, [(interval.start_ns, 1, "TRADE", 128)])
    # Oct 3 absent: do not skip it to select on Oct 6.
    with pytest.raises(SelectionUnavailable, match="Missing"):
        dr.get_front_contract("ES", "2025-10-06", data_root=tmp_path)
    with pytest.raises(SelectionUnavailable, match="Unqualified calendar"):
        dr.get_front_contract("NIY", "2025-11-27", window="asia", data_root=tmp_path)
    with pytest.raises(ValueError, match="Choose window"):
        dr.get_front_contract("NIY", "2025-10-06", data_root=tmp_path)
    _write(tmp_path, "ESZ25", day, [(interval.start_ns, 100, "CLEAR", 128)])
    with pytest.raises(SelectionUnavailable, match="No positive"):
        dr.get_front_contract("ES", "2025-10-03", data_root=tmp_path)


def test_expiry_guard_and_year_decoding(tmp_path):
    assert _expiry_guard("NIY", "NIYZ25", date(2025, 12, 10))
    assert not _expiry_guard("NIY", "NIYZ25", date(2025, 12, 11))
    assert not _expiry_guard("NIY", "NIYZ25", date(2026, 1, 2))
    assert _expiry_guard("HSI", "HSIG26", date(2026, 2, 25))
    assert not _expiry_guard("HSI", "HSIG26", date(2026, 2, 26))
    day = date(2026, 2, 25)
    interval = research_intervals("HSI", day, "day")[0]
    _write(tmp_path, "HSIG26", day, [(interval.start_ns, 100, "TRADE", 128)])
    _write(tmp_path, "HSIH26", day, [(interval.start_ns, 1, "TRADE", 128)])
    assert dr.get_front_contract("HSI", "2026-02-26", data_root=tmp_path) == "HSIH26"


def test_asia_and_us_use_corresponding_prior_windows(tmp_path):
    ref, target = date(2025, 6, 16), date(2025, 6, 17)
    asia, = research_intervals("NIY", ref, "asia")
    us, = research_intervals("NIY", ref, "us")
    for contract, a, u in (("NIYU25", 10, 1), ("NIYZ25", 1, 10)):
        _write(tmp_path, contract, ref, [
            (asia.start_ns, a, "TRADE", 128), (us.start_ns, u, "TRADE", 128),
        ])
    assert dr.get_front_contract("NIY", target, window="asia", data_root=tmp_path) == "NIYU25"
    assert dr.get_front_contract("NIY", target, window="us", data_root=tmp_path) == "NIYZ25"


def test_hkex_target_evening_in_shared_reference_file(tmp_path):
    ref, target = date(2026, 2, 3), date(2026, 2, 4)
    cal = historical_calendar("HSI")
    previous, am, pm = cal.session_intervals(ref)
    next_evening = cal.session_intervals(target)[0]
    assert physical_labels("HSI", (next_evening,)) == (ref,)
    for contract in ("HSIG26", "HSIH26"):
        _write(tmp_path, contract, date(2026, 2, 2), [(previous.start_ns, 1, "TRADE", 128)])
    _write(tmp_path, "HSIG26", ref, [(am.start_ns, 100, "TRADE", 128)])
    _write(tmp_path, "HSIH26", ref, [(am.start_ns, 1, "TRADE", 128)])
    args = dict(window="exchange", data_root=tmp_path)
    assert dr.get_front_contract("HSI", target, **args) == "HSIG26"
    _write(tmp_path, "HSIH26", ref, [(am.start_ns, 1, "TRADE", 128),
                                    (next_evening.start_ns, 2**32-1, "TRADE", 128)])
    assert dr.get_front_contract("HSI", target, **args) == "HSIG26"
