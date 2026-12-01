"""Source revision, Git provenance and exact Trades Only footer/statistics tests."""
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import shutil
import subprocess

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import (
    GeneratorIdentity, SourceChangedError, assert_source_unchanged, assert_source_path_unchanged,
    fingerprint_source, resolve_git_identity,
)
from DestinyResearch.data.derived.build_trades import _open_trade_source, iter_trade_batches
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA
from DestinyResearch.data.derived.metadata import (
    TRADES_GENERATOR_VERSION, UINT64_MAX, TradeStatistics, trades_footer_metadata,
)
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA


def _source(tmp_path):
    path = tmp_path / "normalized" / "fixture.parquet"
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(b"physical source bytes")
    return path


@pytest.mark.parametrize("chunk_size", [1, 7, 8 * 1024 * 1024])
def test_hash_and_rewind(tmp_path, chunk_size):
    path = _source(tmp_path)
    with path.open("rb") as fh:
        fh.seek(3)
        fp = fingerprint_source(path, fh, data_root=tmp_path, chunk_size=chunk_size)
        assert fp.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
        assert fp.relative_path == "normalized/fixture.parquet"
        assert fp.stat.size_bytes == path.stat().st_size
        assert fh.tell() == 0
        assert_source_unchanged(path, fh, fp)


@pytest.mark.parametrize("change", ["modify", "replace", "remove", "mtime"])
def test_source_change_after_hash(tmp_path, change):
    path = _source(tmp_path)
    with path.open("rb") as fh:
        fp = fingerprint_source(path, fh, data_root=tmp_path)
        if change == "modify":
            path.write_bytes(b"different source bytes")
        elif change == "replace":
            alternate = path.with_suffix(".tmp")
            alternate.write_bytes(path.read_bytes())
            os.utime(alternate, ns=(path.stat().st_atime_ns, path.stat().st_mtime_ns))
            os.replace(alternate, path)
        elif change == "remove":
            path.unlink()
        else:
            info = path.stat()
            os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 1_000_000_000))
        with pytest.raises(SourceChangedError):
            assert_source_unchanged(path, fh, fp)


def test_wrong_descriptor_and_path_escape(tmp_path):
    path = _source(tmp_path)
    other = tmp_path / "other"
    other.write_bytes(b"other")
    with other.open("rb") as fh:
        with pytest.raises(SourceChangedError):
            fingerprint_source(path, fh, data_root=tmp_path)
        with pytest.raises(ValueError):
            fingerprint_source(other, fh, data_root=tmp_path / "normalized")


def test_symlink_redirect_is_not_canonical_source(tmp_path):
    path = _source(tmp_path)
    alias = path.with_name("alias.parquet")
    alias.symlink_to(path)
    with alias.open("rb") as fh:
        with pytest.raises(ValueError, match="redirects"):
            fingerprint_source(alias, fh, data_root=tmp_path)


def test_same_descriptor_hash_then_parquet(tmp_path):
    path = tmp_path / "normalized" / "fixture.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"value": [1, 2, 3]}), path)
    with path.open("rb") as fh:
        fp = fingerprint_source(path, fh, data_root=tmp_path)
        # Keep the Python handle owned by this scope, even after closing the
        # Arrow reader. The builder will check source identity before replace.
        parquet = pq.ParquetFile(fh)
        assert parquet.metadata.num_rows == 3
        assert sum(b.num_rows for b in parquet.iter_batches(batch_size=2)) == 3
        parquet.close()
        assert not fh.closed
        assert_source_unchanged(path, fh, fp)


@pytest.fixture
def repo(tmp_path):
    if shutil.which("git") is None:
        pytest.skip("Git executable required for provenance fixture")
    root = tmp_path / "repo"
    root.mkdir()

    def git(*args):
        return subprocess.run(["git", "-C", str(root), *args], check=True,
                              capture_output=True, text=True).stdout.strip()

    git("init")
    git("config", "user.name", "Fixture")
    git("config", "user.email", "fixture@example.invalid")
    git("config", "commit.gpgsign", "false")
    (root / "tracked.txt").write_text("v1")
    git("add", "tracked.txt")
    git("commit", "-m", "fixture")
    return root, git


def test_clean_git_identity(repo):
    root, git = repo
    identity = resolve_git_identity(root, version=TRADES_GENERATOR_VERSION)
    assert identity.git_commit == git("rev-parse", "HEAD")
    assert identity.version == "1.0.0"


@pytest.mark.parametrize("dirty", ["untracked", "unstaged", "staged"])
def test_dirty_git_refused(repo, dirty):
    root, git = repo
    if dirty == "untracked":
        (root / "untracked.txt").write_text("x")
    else:
        (root / "tracked.txt").write_text("v2")
        if dirty == "staged":
            git("add", "tracked.txt")
    with pytest.raises(RuntimeError, match="clean Git working tree"):
        resolve_git_identity(root, version="1.0.0")


def _batch():
    rows = []
    for i, (side, size, price, flags, norm) in enumerate([
        ("BID", 4294967295, -2, 0x81, 0x0020),
        ("ASK", 4294967295, 9223372036854775807, 0x28, 0x0010),
        ("NONE", 0, 0, 0x04, 0x8000),
        ("OTHER", 7, 9, 0xFF, 0xFFFF),
    ]):
        rows.append(dict(ts_event=i, ts_recv=i, price=price, size=size, side=side,
                         order_id=i, flags=flags, norm_flags=norm, sequence=i,
                         subsequence=0, publisher_id=1, instrument_id=2,
                         source_row_index=i * 3))
    return pa.RecordBatch.from_pylist(rows, schema=TRADES_SCHEMA)


def test_incremental_integer_statistics():
    batch = _batch()
    s = TradeStatistics()
    s.update(batch.slice(0, 1))
    s.update(batch.slice(1, 3))
    assert s.trade_count == 4
    assert s.trade_volume == 8589934597
    q = s.quality_counters
    assert q["side.BID.volume"] == q["side.ASK.volume"] == 4294967295
    assert q["side.NONE.count"] == q["side.OTHER.count"] == 1
    assert q["side.NONE.volume"] == 0 and q["side.OTHER.volume"] == 7
    assert sum(q[f"side.{side}.count"] for side in ("BID", "ASK", "NONE", "OTHER")) == 4
    assert q["flags.F_LAST"] == q["flags.F_BAD_TS_RECV"] == 2
    assert q["flags.unknown_bits"] == q["norm_flags.unknown_bits"] == 2
    assert q["norm_flags.N_INFERRED_SIZE"] == 2
    assert q["price.undefined"] == q["price.zero"] == q["price.negative"] == 1
    assert q["size.zero"] == q["ts_event.zero"] == q["ts_recv.zero"] == 1
    one = TradeStatistics()
    one.update(batch)
    assert one == s


@pytest.mark.parametrize("field", ["trade_count", "trade_volume"])
def test_overflow_fails_without_partial_update(field):
    s = TradeStatistics()
    setattr(s, field, UINT64_MAX)
    before = (s.trade_count, s.trade_volume, s.quality_counters.copy())
    with pytest.raises(OverflowError):
        s.update(_batch())
    assert (s.trade_count, s.trade_volume, s.quality_counters) == before


@pytest.mark.parametrize("empty", [True, False])
def test_footer_roundtrip(tmp_path, empty):
    path = _source(tmp_path)
    with path.open("rb") as fh:
        source = fingerprint_source(path, fh, data_root=tmp_path)
    s = TradeStatistics()
    batch = _batch()
    if not empty:
        s.update(batch)
    generator = GeneratorIdentity("1.0.0", "a" * 40)
    when = datetime(2026, 12, 1, 11, 0, tzinfo=timezone.utc)
    metadata = trades_footer_metadata(source, source_row_count=12,
                                      generator=generator, stats=s, generated_at_utc=when)
    expected = {
        "destiny.dataset": "trades",
        "destiny.schema_version": "1.0.0",
        "destiny.contract_version": "1.0.0",
        "destiny.source.dataset": "mbo",
        "destiny.source.path": "normalized/fixture.parquet",
        "destiny.source.sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "destiny.source.size_bytes": str(path.stat().st_size),
        "destiny.source.mtime_ns": str(path.stat().st_mtime_ns),
        "destiny.source.row_count": "12",
        "destiny.generator.version": "1.0.0",
        "destiny.generator.git_commit": "a" * 40,
        "destiny.generated_at_utc": "2026-12-01T11:00:00+00:00",
        "destiny.trade_count": "0" if empty else "4",
        "destiny.trade_volume": "0" if empty else "8589934597",
    }
    assert metadata == expected
    out = tmp_path / "trades.parquet"
    with pq.ParquetWriter(out, TRADES_SCHEMA, compression="zstd") as writer:
        if not empty:
            writer.write_batch(batch)
        # Counters are final only after writing the last batch.
        writer.add_key_value_metadata(metadata)
    footer = pq.read_metadata(out)
    assert footer.num_rows == s.trade_count
    assert footer.schema.to_arrow_schema().equals(TRADES_SCHEMA, check_metadata=False)
    assert {k.decode(): v.decode() for k, v in footer.metadata.items()
            if k.startswith(b"destiny.")} == expected
    assert b"ARROW:schema" in footer.metadata


def test_metadata_rejects_bad_values(tmp_path):
    path = _source(tmp_path)
    with path.open("rb") as fh:
        source = fingerprint_source(path, fh, data_root=tmp_path)
    gen = GeneratorIdentity("1.0.0", "b" * 40)
    when = datetime(2026, 12, 1, tzinfo=timezone.utc)
    stats = TradeStatistics()
    stats.update(_batch())
    for bad in [replace(source, relative_path="/normalized/file"),
                replace(source, relative_path="normalized/../file"),
                replace(source, sha256="not-a-hash")]:
        with pytest.raises(ValueError):
            trades_footer_metadata(bad, source_row_count=12, generator=gen,
                                   stats=stats, generated_at_utc=when)
    with pytest.raises(ValueError):
        trades_footer_metadata(source, source_row_count=3, generator=gen,
                               stats=stats, generated_at_utc=when)
    with pytest.raises(ValueError):
        trades_footer_metadata(source, source_row_count=12, generator=gen,
                               stats=stats, generated_at_utc=when.replace(tzinfo=None))


def test_integrated_hash_extract_and_count(tmp_path):
    contract = "HSIG26"
    source_path = partition_path("mbo", contract, "2026-02-02", tmp_path)
    source_path.parent.mkdir(parents=True)
    source_rows = []
    for i, action in enumerate(("ADD", "TRADE", "FILL", "CANCEL", "TRADE")):
        source_rows.append(dict(ts_event=i, ts_recv=i, venue="HKEX", product="HSI",
                                contract=contract, action=action, side="BID",
                                price=100, size=i, order_id=i, flags=0,
                                norm_flags=0, sequence=i, subsequence=0,
                                publisher_id=1, instrument_id=2))
    pq.write_table(pa.Table.from_pylist(source_rows, schema=NORMALIZED_MBO_SCHEMA),
                   source_path, row_group_size=2)
    s = TradeStatistics()
    with _open_trade_source(source_path, data_root=tmp_path) as (fh, parquet, fp):
        batches = list(iter_trade_batches(parquet, contract=contract,
                                          batch_size=1, stats=s))
        assert fp.sha256 == hashlib.sha256(source_path.read_bytes()).hexdigest()
        assert parquet.metadata.num_rows == 5
        assert_source_unchanged(source_path, fh, fp)
        assert s.trade_count == 2 and s.trade_volume == 5
        assert pa.Table.from_batches(batches)["source_row_index"].to_pylist() == [1, 4]
    assert fh.closed



def test_symlink_replacement_with_same_target_inode_is_rejected(tmp_path):
    path = _source(tmp_path)
    moved = path.with_suffix(".backup")
    with path.open("rb") as fh:
        fp = fingerprint_source(path, fh, data_root=tmp_path)
        path.rename(moved)
        path.symlink_to(moved)
        with pytest.raises(SourceChangedError):
            assert_source_unchanged(path, fh, fp)
    with pytest.raises(SourceChangedError):
        assert_source_path_unchanged(path, fp)
