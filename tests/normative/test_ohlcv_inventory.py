"""OHLCV inventory is footer-only, interval-aware, and read-only."""
import pyarrow.parquet as pq

import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived import build_ohlcv as builder
from DestinyResearch.data.paths import ohlcv_partition_path
from test_ohlcv_freshness import tape, DAY, NEXT, D, CONTRACT
from test_ohlcv_api import generate


def test_interval_coverage_and_invalid_footers(tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.1", "a"*40))
    tape(tmp_path, DAY, [D])
    tape(tmp_path, NEXT, [])
    generate(tmp_path, ("1s", "1m"))
    bad = ohlcv_partition_path(CONTRACT, DAY, "1s", tmp_path)
    bad.write_bytes(b"corrupt")
    alias = ohlcv_partition_path(CONTRACT, DAY, "1m", tmp_path)
    alias = tmp_path / str(alias.relative_to(tmp_path)).replace("interval=1m", "interval=60s")
    alias.parent.mkdir(parents=True)
    alias.write_bytes(b"noncanonical alias")
    before = {p: p.stat().st_mtime_ns for p in tmp_path.rglob("*") if p.is_file()}

    def forbidden(*args, **kwargs):
        raise AssertionError("Inventory cannot read event/bar columns")

    for name in ("iter_batches", "read", "read_row_group"):
        monkeypatch.setattr(pq.ParquetFile, name, forbidden)
    monkeypatch.setattr(pq, "read_table", forbidden)
    inv = dr.inventory(data_root=tmp_path)
    rows = [r for r in inv.partitions.to_pylist() if r["dataset"] == "ohlcv"]
    assert len(rows) == 5
    assert {r["status"] for r in rows} == {"ok", "empty", "footer_error", "invalid_path"}
    coverage = {r["interval"]: r for r in inv.coverage.to_pylist()
                if r["dataset"] == "ohlcv" and r["product"] == "ES"}
    assert set(coverage) == {"1s", "1m"}
    assert coverage["1s"]["partitions"] == coverage["1m"]["partitions"] == 2
    assert coverage["1s"]["valid_footers"] == 1
    assert coverage["1m"]["valid_footers"] == 2
    assert coverage["1m"]["empty_partitions"] == 1
    assert coverage["1m"]["rows_in_valid_footers"] == 1
    assert inv.parity.num_rows == 0
    assert inv.trades_parity.num_rows == 2
    assert {p: p.stat().st_mtime_ns for p in tmp_path.rglob("*") if p.is_file()} == before
