"""Synthetic tests for the metadata-only Data Management inventory."""
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA, REJECTED_EVENTS_SCHEMA
from reconstruction.build_mbp1 import MBP1_SCHEMA


def _empty(root, dataset, day="2025-10-01", schema=None):
    path = partition_path(dataset, "ESZ25", day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    if schema is None:
        schema = NORMALIZED_MBO_SCHEMA if dataset == "mbo" else MBP1_SCHEMA
    pq.write_table(pa.Table.from_batches([], schema=schema), path)
    return path


def _snapshot(root):
    return {p.relative_to(root): (p.stat().st_size, p.stat().st_mtime_ns)
            for p in root.rglob("*") if p.is_file()}


def test_missing_root_and_empty_root(tmp_path):
    with pytest.raises(FileNotFoundError):
        dr.inventory(data_root=tmp_path / "absent")
    result = dr.inventory(data_root=tmp_path)
    assert result.partitions.num_rows == result.parity.num_rows == 0
    assert set(result.layers["status"].to_pylist()) == {"missing"}
    assert "no_complete_active_layer" in result.issues["code"].to_pylist()
    assert result.disk_total_bytes > 0
    assert not list(tmp_path.iterdir())


def test_footer_only_and_read_only(tmp_path, monkeypatch):
    _empty(tmp_path, "mbo")
    _empty(tmp_path, "mbp1")
    before = _snapshot(tmp_path)

    def forbidden(*args, **kwargs):
        raise AssertionError("event column read is forbidden")

    monkeypatch.setattr(pq, "read_table", forbidden)
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", forbidden)
    monkeypatch.setattr(pq.ParquetFile, "read", forbidden)
    monkeypatch.setattr(pq.ParquetFile, "read_row_group", forbidden)
    result = dr.inventory(data_root=tmp_path)
    assert result.partitions.num_rows == 2
    assert result.partitions["status"].to_pylist() == ["empty", "empty"]
    assert result.parity["status"].to_pylist() == ["paired"]
    assert _snapshot(tmp_path) == before


def test_corrupt_schema_rejected_and_temp(tmp_path):
    good = _empty(tmp_path, "mbo")
    _empty(tmp_path, "mbp1", schema=pa.schema([("bad", pa.int64())]))
    corrupt = partition_path("mbo", "ESZ25", "2025-10-02", tmp_path)
    corrupt.write_bytes(b"not parquet")
    sidecar = good.with_name(good.name.replace("_mbo.parquet", "_rejected.parquet"))
    pq.write_table(pa.Table.from_batches([], schema=REJECTED_EVENTS_SCHEMA), sidecar)
    good.with_name(".staged.tmp").write_bytes(b"partial")
    good.with_name("wrong.parquet").write_bytes(b"unknown")
    result = dr.inventory(data_root=tmp_path)
    assert set(result.issues["code"].to_pylist()) >= {
        "invalid_schema", "footer_error", "temporary_file", "invalid_path",
    }
    assert set(result.parity["status"].to_pylist()) == {"invalid_peer", "mbo_only"}
    assert result.parity.num_rows == 2
    assert result.partitions.filter(pc.equal(
        result.partitions["file_kind"], "rejected_sidecar")).num_rows == 1
    es = result.coverage.filter(pc.and_(
        pc.equal(result.coverage["dataset"], "mbo"),
        pc.equal(result.coverage["product"], "ES"))).to_pylist()[0]
    assert es["partitions"] == 2
    assert es["valid_footers"] == 1
    assert es["invalid_partitions"] == 1


def test_legacy_comparison_not_deletion(tmp_path):
    active = _empty(tmp_path, "mbo")
    old = tmp_path / "old_normalized" / active.relative_to(tmp_path / "normalized")
    old.parent.mkdir(parents=True)
    old.write_bytes(active.read_bytes())
    # A legacy-only physical key must be surfaced, not silently discarded.
    unique = old.with_name(old.name.replace("20251001", "20251002"))
    unique.write_bytes(active.read_bytes())
    (old.parent / "notes.txt").write_text("legacy notes")
    before = _snapshot(tmp_path)
    result = dr.inventory(data_root=tmp_path)
    assert set(result.legacy["current_status"].to_pylist()) == {"empty", "missing", "not_comparable"}
    assert result.legacy.num_rows == 3
    assert result.parity.num_rows == 1
    assert _snapshot(tmp_path) == before


def test_symlink_and_unregistered_layers(tmp_path):
    active = _empty(tmp_path, "mbo")
    derived = tmp_path / "derived"
    derived.mkdir()
    (derived / "unregistered.parquet").write_bytes(b"not inspected in V1")
    (active.parent / "linked.parquet").symlink_to(active)
    (tmp_path / "old_reconstructed").symlink_to(tmp_path / "normalized",
                                                target_is_directory=True)
    result = dr.inventory(data_root=tmp_path)
    assert result.partitions.num_rows == 1
    assert set(result.issues["code"].to_pylist()) >= {"non_regular_skipped", "invalid_layer"}
    layers = {r["layer"]: r for r in result.layers.to_pylist()}
    assert layers["derived"]["files"] == 1
    assert layers["normalized"]["status"] == "partial"
    assert layers["old_reconstructed"]["status"] == "invalid"


def test_nonempty_footer_counts(tmp_path):
    path = _empty(tmp_path, "mbo")
    row = dict(ts_event=1, ts_recv=2, venue="CME", product="ES", contract="ESZ25",
               action="TRADE", side="BID", price=100, size=1, order_id=0,
               flags=128, norm_flags=0, sequence=1, subsequence=0,
               publisher_id=1, instrument_id=1)
    pq.write_table(pa.Table.from_pylist([row, row], schema=NORMALIZED_MBO_SCHEMA),
                   path, row_group_size=1)
    result = dr.inventory(data_root=tmp_path)
    r = result.partitions.to_pylist()[0]
    assert (r["n_rows"], r["n_row_groups"], r["status"]) == (2, 2, "ok")
    assert result.contract_coverage["rows_in_valid_footers"].to_pylist() == [2]
