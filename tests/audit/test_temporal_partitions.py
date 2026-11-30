"""Synthetic audit fixtures; no historical dataset or full row scans needed."""
from datetime import date
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from audit_temporal_partitions import audit, inspect_partition, _SCHEMA, _weekly_labels
from DestinyResearch.data.paths import partition_path
from ingestion.sessions import NS_PER_DAY, regular_session_intervals, utc_day_bounds


def _write(root, dataset, contract, day, recv, event=None, **options):
    path = partition_path(dataset, contract, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table({"ts_recv": pa.array(recv, type=pa.uint64()),
                  "ts_event": pa.array(recv if event is None else event, type=pa.uint64())}),
        path, row_group_size=2, **options
    )
    return path


def test_sunday_nominal_monday_and_weekly_labels(tmp_path):
    sunday = date(2025, 6, 15)
    monday = date(2025, 6, 16)
    interval, = regular_session_intervals("NIY", monday)
    points = [interval.start_ns, interval.start_ns + 1]
    path = _write(tmp_path, "mbo", "NIYU25", sunday, points)
    r = inspect_partition(tmp_path, "mbo", path)
    assert r["weekday"] == "Sun"
    assert r["sunday_nominal_recv_relation"] == "inside_nominal_monday"
    assert r["ts_recv_min_utc_day_offset"] == r["ts_recv_max_utc_day_offset"] == 0
    assert _weekly_labels({f"2025-06-{i:02}" for i in range(15, 21)}) == {
        "weeks_observed": 1, "distinct_dates_per_week": {6: 1}, "sunday_through_friday_weeks": 1,
    }


def test_full_footers_and_overlap_independent_clocks(tmp_path, monkeypatch):
    day = date(2026, 2, 3)
    start = utc_day_bounds(day).start_ns
    next_day = date(2026, 2, 4)
    # First file spills across both UTC boundaries. Its receive envelope
    # overlaps the next partition while the event envelope does not.
    _write(tmp_path, "mbo", "HSIG26", day,
           [start - 1, start + 10, start + NS_PER_DAY + 1],
           event=[start - 1, start + 10, start + 20])
    _write(tmp_path, "mbo", "HSIG26", next_day,
           [start + NS_PER_DAY + 1, start + NS_PER_DAY + 2])
    _write(tmp_path, "mbp1", "HSIG26", day, [start + 10])

    def fail(*args, **kwargs):
        raise AssertionError("Audit must not read Parquet data pages")

    monkeypatch.setattr(pq, "read_table", fail)
    monkeypatch.setattr(pq.ParquetFile, "read", fail)
    monkeypatch.setattr(pq.ParquetFile, "read_row_group", fail)
    rows, summary = audit(tmp_path)
    assert summary["metadata_audit_complete"]
    assert summary["files_by_dataset"] == {"mbo": 2, "mbp1": 1}
    assert summary["partition_key_differences"]["mbo_only"]["count"] == 1
    assert summary["partition_key_differences"]["mbp1_only"]["count"] == 0
    a, b = [r for r in rows if r["dataset"] == "mbo"]
    assert a["ts_recv_min_utc_day_offset"] == -1
    assert a["ts_recv_max_utc_day_offset"] == 1
    assert b["ts_recv_overlap_prior"] is True
    assert b["ts_event_overlap_prior"] is False
    assert b["ts_recv_prior_max_partition_date"] == day.isoformat()
    assert b["ts_recv_overlap_partition_date"] == day.isoformat()
    assert b["ts_recv_chronology_conflict"] is True
    assert a["paired_partition"] is True
    assert b["paired_partition"] is False
    # Both report formats must serialize without reading event data.
    assert pa.Table.from_pylist(rows, schema=_SCHEMA).num_rows == 3
    json.dumps(summary)


def test_missing_statistics_never_infer_partial_bounds(tmp_path):
    day = date(2025, 10, 1)
    start = utc_day_bounds(day).start_ns
    path = _write(tmp_path, "mbo", "ESZ25", day, [start, start + 1, start + 2],
                  write_statistics=["ts_event"])
    r = inspect_partition(tmp_path, "mbo", path)
    assert r["ts_event_status"] == "complete"
    assert r["ts_recv_status"] == "missing_statistics"
    assert r["ts_recv_missing_groups"] == 2
    assert "ts_recv_min_ns" not in r and "ts_recv_max_ns" not in r


def test_unknown_prior_bounds_prevent_negative_overlap_claim(tmp_path):
    day1, day2 = date(2025, 10, 1), date(2025, 10, 2)
    a, b = utc_day_bounds(day1).start_ns, utc_day_bounds(day2).start_ns
    _write(tmp_path, "mbo", "ESZ25", day1, [a], write_statistics=False)
    _write(tmp_path, "mbo", "ESZ25", day2, [b])
    _write(tmp_path, "mbp1", "ESZ25", day2, [b])
    rows, summary = audit(tmp_path)
    assert not summary["metadata_audit_complete"]
    assert summary["incomplete_files"] == 1
    r = next(r for r in rows if r["dataset"] == "mbo" and r["partition_date"] == day2.isoformat())
    assert r.get("ts_recv_overlap_prior") is None


def test_empty_null_and_bad_footer_are_distinct(tmp_path):
    day = date(2025, 10, 1)
    start = utc_day_bounds(day).start_ns
    empty = _write(tmp_path, "mbo", "ESZ25", day, [])
    assert inspect_partition(tmp_path, "mbo", empty)["ts_recv_status"] == "empty"
    nulls = _write(tmp_path, "mbo", "ESZ25", date(2025, 10, 2), [start, None])
    r = inspect_partition(tmp_path, "mbo", nulls)
    assert r["ts_recv_status"] == "invalid_statistics_or_nulls"
    assert r["ts_recv_null_count"] == 1
    nulls.write_bytes(b"not a parquet file")
    assert inspect_partition(tmp_path, "mbo", nulls)["status"] == "footer_error"
    misplaced = empty.with_name("bad.parquet")
    misplaced.write_bytes(b"bad")
    assert inspect_partition(tmp_path, "mbo", misplaced)["status"] == "invalid_path"


def test_empty_root_and_old_layers(tmp_path):
    (tmp_path / "old_normalized").mkdir()
    (tmp_path / "old_normalized" / "old.parquet").write_bytes(b"ignored")
    rows, summary = audit(tmp_path)
    assert rows == []
    assert not summary["metadata_audit_complete"]
    assert set(summary["missing_layers"]) == {"normalized", "reconstructed"}


def test_inverted_disjoint_envelopes_are_not_overlaps(tmp_path):
    day1, day2 = date(2025, 10, 1), date(2025, 10, 2)
    a = utc_day_bounds(day1).start_ns
    _write(tmp_path, "mbo", "ESZ25", day1, [a + 100, a + 200])
    _write(tmp_path, "mbo", "ESZ25", day2, [a + 10, a + 20])
    rows, summary = audit(tmp_path)
    later = rows[1]
    assert later["ts_recv_chronology_conflict"] is True
    assert later["ts_recv_overlap_prior"] is False
    assert summary["groups"][0]["ts_recv"]["known_overlap_candidates"] == 0
    assert summary["groups"][0]["ts_recv"]["known_chronology_conflicts"] == 1


def test_rejected_sidecar_is_not_a_canonical_partition(tmp_path):
    from ingestion.schema import REJECTED_EVENTS_SCHEMA
    day = date(2026, 2, 3)
    start = utc_day_bounds(day).start_ns
    path = _write(tmp_path, "mbo", "HSIG26", day, [start])
    _write(tmp_path, "mbp1", "HSIG26", day, [start])
    sidecar = path.with_name(path.name.replace("_mbo.parquet", "_rejected.parquet"))
    pq.write_table(pa.Table.from_batches([], schema=REJECTED_EVENTS_SCHEMA), sidecar)
    rows, summary = audit(tmp_path)
    assert summary["metadata_audit_complete"]
    assert summary["files_by_dataset"] == {"mbo": 1, "mbp1": 1}
    assert summary["rejected_sidecars"]["files"] == 1
    assert summary["rejected_sidecars"]["status_counts"] == {"ok": 1}
    rejected, = [r for r in rows if r["file_kind"] == "rejected_sidecar"]
    assert rejected.get("paired_partition") is None
    assert rejected.get("ts_recv_status") is None
    # A canonical-looking but corrupt auxiliary file is still reported.
    sidecar.write_bytes(b"corrupt")
    _, summary = audit(tmp_path)
    assert not summary["metadata_audit_complete"]
    assert summary["rejected_sidecars"]["status_counts"] == {"footer_error": 1}


def test_targeted_snapshot_and_hkex_phase(tmp_path):
    import duckdb
    from diagnose_temporal_samples import diagnose_file, select_samples
    from ingestion.sessions import local_boundary_ns
    from datetime import time

    day = date(2025, 10, 5)
    utc = utc_day_bounds(day)
    path = partition_path("mbo", "ESZ25", day, tmp_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({
        "ts_event": pa.array([utc.start_ns - 1, utc.start_ns + 1], type=pa.uint64()),
        "ts_recv": pa.array([utc.start_ns, utc.start_ns + 2], type=pa.uint64()),
        "action": ["ADD", "TRADE"], "flags": pa.array([40, 132], type=pa.uint8()),
    }), path)
    r = inspect_partition(tmp_path, "mbo", path)
    selected, = select_samples([r])
    assert selected[1] == ["prior_utc_event"]
    with duckdb.connect() as con:
        result = diagnose_file(con, tmp_path, *selected)
        assert result["row_count_matches_audit"]
        snapshot, = [g for g in result["groups"] if g["snapshot"]]
        assert snapshot["bad_recv"] and snapshot["event_before_utc_day"]
        assert snapshot["n_rows"] == 1
        trade, = [g for g in result["groups"] if g["action"] == "TRADE"]
        assert trade["maybe_bad_book"] and not trade["bad_recv"]
        assert "bad_event" not in trade

        day = date(2026, 2, 16)
        clock = local_boundary_ns(day, time(12, 15), "Asia/Hong_Kong")
        path = partition_path("mbo", "HSIG26", day, tmp_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({
            "ts_event": pa.array([clock], type=pa.uint64()),
            "ts_recv": pa.array([clock], type=pa.uint64()),
            "action": ["TRADE"], "flags": pa.array([128], type=pa.uint8()),
        }), path)
        row = inspect_partition(tmp_path, "mbo", path)
        result = diagnose_file(con, tmp_path, row, ["hkex_holiday_check"])
        assert result["groups"][0]["phase"] == "morning"
