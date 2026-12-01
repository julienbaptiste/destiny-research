"""End-to-end build and failure-atomicity tests on synthetic canonical data."""
import hashlib
import importlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import GeneratorIdentity, SourceChangedError
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.paths import partition_path, trades_partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


builder = importlib.import_module("DestinyResearch.data.derived.build_trades")
atomic = importlib.import_module("DestinyResearch.data.common.atomic")
CONTRACT = "HSIG26"
DAY = "20260202"


@pytest.fixture
def identity(monkeypatch):
    # Git cleanliness itself is exercised with a real temporary Git repository
    # in test_trades_lineage; isolate filesystem and Arrow faults here.
    identity = GeneratorIdentity("1.0.0", "a" * 40)
    monkeypatch.setattr(builder, "resolve_git_identity", lambda *a, **k: identity)
    return identity


def _source(root, population="mixed"):
    source = partition_path("mbo", CONTRACT, DAY, root)
    source.parent.mkdir(parents=True)
    rows = []
    actions = [] if population == "empty" else ["ADD", "TRADE", "FILL", "CANCEL", "TRADE"]
    for i, action in enumerate(actions):
        rows.append(dict(ts_event=i, ts_recv=i, venue="HKEX", product="HSI",
                         contract=CONTRACT, action="CLEAR" if population == "no_trades" else action,
                         side="NONE" if i == 4 else "BID", price=100, size=i,
                         order_id=i, flags=0xFF if i == 4 else 0,
                         norm_flags=0, sequence=i, subsequence=0,
                         publisher_id=1, instrument_id=2))
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA), source, row_group_size=2)
    return source


def _build(root, **kwargs):
    return builder.build_trades_partition(CONTRACT, DAY, data_root=root, batch_size=2, **kwargs)


def _no_staging(root):
    assert not list(root.rglob("*.tmp"))


@pytest.mark.parametrize("population,count,volume", [("mixed", 2, 5), ("empty", 0, 0), ("no_trades", 0, 0)])
def test_successful_build_and_empty_tapes(tmp_path, identity, population, count, volume):
    source = _source(tmp_path, population)
    before = source.read_bytes()
    result = _build(tmp_path)
    assert result.trade_count == count and result.trade_volume == volume
    assert result.source_sha256 == hashlib.sha256(before).hexdigest()
    assert result.destination_path == trades_partition_path(CONTRACT, DAY, tmp_path)
    with pq.ParquetFile(result.destination_path) as parquet:
        assert parquet.schema_arrow.equals(TRADES_SCHEMA, check_metadata=False)
        assert parquet.metadata.num_rows == count
        assert parquet.metadata.metadata[b"destiny.generator.git_commit"] == b"a" * 40
        assert parquet.metadata.metadata[b"destiny.trade_volume"] == str(volume).encode()
        assert parquet.read()["source_row_index"].to_pylist() == ([1, 4] if count else [])
    assert result.output_size_bytes == result.destination_path.stat().st_size
    assert source.read_bytes() == before
    _no_staging(tmp_path)


def test_overwrite_explicit_and_idempotent(tmp_path, identity):
    _source(tmp_path)
    first = _build(tmp_path)
    before = first.destination_path.read_bytes()
    with pytest.raises(FileExistsError):
        _build(tmp_path)
    assert first.destination_path.read_bytes() == before
    rows = pq.ParquetFile(first.destination_path).read().to_pylist()
    second = _build(tmp_path, overwrite=True)
    assert pq.ParquetFile(second.destination_path).read().to_pylist() == rows
    assert first.source_sha256 == second.source_sha256
    _no_staging(tmp_path)


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("fault", ["write", "close", "metadata", "validation", "source_mutation", "replace"])
def test_failed_build_preserves_destination(tmp_path, identity, monkeypatch, existing, fault):
    source = _source(tmp_path)
    destination = trades_partition_path(CONTRACT, DAY, tmp_path)
    old = b"old destination must survive"
    if existing:
        destination.parent.mkdir(parents=True)
        destination.write_bytes(old)

    def fail(*a, **kw):
        raise RuntimeError("injected failure")

    if fault in {"write", "close", "metadata"}:
        real = pq.ParquetWriter

        class FaultWriter:
            def __init__(self, *a, **kw):
                self.writer = real(*a, **kw)

            def write_batch(self, batch):
                if fault == "write":
                    fail()
                self.writer.write_batch(batch)

            def add_key_value_metadata(self, metadata):
                if fault == "metadata":
                    fail()
                self.writer.add_key_value_metadata(metadata)

            def close(self):
                self.writer.close()
                if fault == "close":
                    fail()

        monkeypatch.setattr(builder.pq, "ParquetWriter", FaultWriter)
    elif fault == "validation":
        monkeypatch.setattr(builder, "validate_staged_trades", fail)
    elif fault == "source_mutation":
        real_validate = builder.validate_staged_trades

        def mutate(*a, **kw):
            result = real_validate(*a, **kw)
            with source.open("ab") as fh:
                fh.write(b"changed")
            return result

        monkeypatch.setattr(builder, "validate_staged_trades", mutate)
    elif fault == "replace":
        monkeypatch.setattr(atomic.os, "replace", fail)

    with pytest.raises((RuntimeError, SourceChangedError)):
        _build(tmp_path, overwrite=existing)
    if existing:
        assert destination.read_bytes() == old
    else:
        assert not destination.exists()
    _no_staging(tmp_path)


def test_reject_destination_symlink(tmp_path, identity):
    source = _source(tmp_path)
    destination = trades_partition_path(CONTRACT, DAY, tmp_path)
    destination.parent.mkdir(parents=True)
    destination.symlink_to(source)
    before = source.read_bytes()
    with pytest.raises(ValueError, match="Symlink"):
        _build(tmp_path, overwrite=True)
    assert destination.is_symlink() and source.read_bytes() == before
    _no_staging(tmp_path)



@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("which_reader", ["source", "staged"])
def test_reader_close_failure_blocks_publication(tmp_path, identity, monkeypatch,
                                                existing, which_reader):
    _source(tmp_path)
    destination = trades_partition_path(CONTRACT, DAY, tmp_path)
    old = b"old tape"
    if existing:
        destination.parent.mkdir(parents=True)
        destination.write_bytes(old)
    real = pq.ParquetFile

    class FaultReader:
        def __init__(self, path_or_handle, *args, **kwargs):
            self.reader = real(path_or_handle, *args, **kwargs)
            self.kind = "staged" if isinstance(path_or_handle, Path) else "source"

        def __getattr__(self, name):
            return getattr(self.reader, name)

        def close(self):
            self.reader.close()
            if self.kind == which_reader:
                raise RuntimeError("injected reader close failure")

    monkeypatch.setattr(pq, "ParquetFile", FaultReader)
    with pytest.raises(RuntimeError, match="reader close failure"):
        _build(tmp_path, overwrite=existing)
    if existing:
        assert destination.read_bytes() == old
    else:
        assert not destination.exists()
    _no_staging(tmp_path)


@pytest.mark.parametrize("fault", ["source_after_close", "changed_git", "dirty_git"])
def test_final_prepublication_checks(tmp_path, identity, monkeypatch, fault):
    source = _source(tmp_path)
    destination = trades_partition_path(CONTRACT, DAY, tmp_path)
    destination.parent.mkdir(parents=True)
    old = b"old tape"
    destination.write_bytes(old)
    calls = 0

    def git_identity(*args, **kwargs):
        nonlocal calls
        calls += 1
        if fault == "dirty_git":
            raise RuntimeError("dirty worktree")
        if calls == 2:
            if fault == "source_after_close":
                with source.open("ab") as fh:
                    fh.write(b"changed after source reader closure")
            else:
                return GeneratorIdentity("1.0.0", "b" * 40)
        return identity

    monkeypatch.setattr(builder, "resolve_git_identity", git_identity)
    with pytest.raises((RuntimeError, SourceChangedError)):
        _build(tmp_path, overwrite=True)
    assert destination.read_bytes() == old
    _no_staging(tmp_path)


def test_primary_error_survives_close_and_cleanup_failure(tmp_path, monkeypatch):
    destination = tmp_path / "output.parquet"
    destination.write_bytes(b"old")
    original_unlink = Path.unlink

    class BrokenResource:
        def close(self):
            raise OSError("secondary close failure")

    with monkeypatch.context() as patch:
        def fail_unlink(self, *args, **kwargs):
            if self.suffix == ".tmp":
                raise OSError("secondary unlink failure")
            return original_unlink(self, *args, **kwargs)

        patch.setattr(Path, "unlink", fail_unlink)
        with pytest.raises(RuntimeError, match="primary failure"):
            with atomic.staged_file(tmp_path, destination, overwrite=True) as staged:
                with atomic.close_preserving_error(BrokenResource()):
                    raise RuntimeError("primary failure")
        assert staged.exists()  # Cleanup cannot remove a deliberately blocked file.
        assert destination.read_bytes() == b"old"
    staged.unlink()
    _no_staging(tmp_path)


@pytest.mark.parametrize("batch_size", [1, 3, 100_000])
def test_semantic_idempotence_across_batch_sizes(tmp_path, identity, batch_size):
    source = _source(tmp_path)
    first = _build(tmp_path)
    with pq.ParquetFile(first.destination_path) as reader:
        rows = reader.read().to_pylist()
    second = builder.build_trades_partition(
        CONTRACT, DAY, data_root=tmp_path, batch_size=batch_size, overwrite=True,
    )
    with pq.ParquetFile(second.destination_path) as reader:
        assert reader.read().to_pylist() == rows
    assert (second.trade_count, second.trade_volume, second.quality_counters) == (
        first.trade_count, first.trade_volume, first.quality_counters,
    )
    assert second.source_sha256 == first.source_sha256 == hashlib.sha256(source.read_bytes()).hexdigest()
    _no_staging(tmp_path)


@pytest.mark.parametrize("invalid", ["corrupt", "wrong_schema", "wrong_identity"])
def test_invalid_source_preserves_existing_output(tmp_path, identity, invalid):
    source = _source(tmp_path)
    if invalid == "corrupt":
        source.write_bytes(b"not parquet")
    elif invalid == "wrong_schema":
        pq.write_table(pa.table({"price": [1]}), source)
    else:
        with pq.ParquetFile(source) as reader:
            rows = reader.read().to_pylist()
        rows[0]["venue"] = "CME"  # Non-TRADE source row.
        pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA), source)
    destination = trades_partition_path(CONTRACT, DAY, tmp_path)
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b"old")
    with pytest.raises((ValueError, OSError, pa.ArrowInvalid)):
        _build(tmp_path, overwrite=True)
    assert destination.read_bytes() == b"old"
    _no_staging(tmp_path)


def test_source_symlink_rejected_before_staging(tmp_path, identity):
    source = _source(tmp_path)
    real = source.with_suffix(".backup")
    source.rename(real)
    source.symlink_to(real)
    with pytest.raises(ValueError, match="Symlink"):
        _build(tmp_path)
    assert not (tmp_path / "derived").exists()


def test_independent_validation_blocks_wrong_writer_values(tmp_path, identity, monkeypatch):
    _source(tmp_path)
    destination = trades_partition_path(CONTRACT, DAY, tmp_path)
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b"old")
    real = pq.ParquetWriter

    class WrongWriter:
        def __init__(self, *args, **kwargs):
            self.writer = real(*args, **kwargs)

        def write_batch(self, batch):
            # Preserve schema, row count and total volume; alter one field.
            columns = list(batch.columns)
            i = batch.schema.get_field_index("price")
            columns[i] = pa.array([-1] * batch.num_rows, type=pa.int64())
            self.writer.write_batch(pa.RecordBatch.from_arrays(columns, schema=batch.schema))

        def __getattr__(self, name):
            return getattr(self.writer, name)

    monkeypatch.setattr(pq, "ParquetWriter", WrongWriter)
    with pytest.raises(ValueError, match="field=price"):
        _build(tmp_path, overwrite=True)
    assert destination.read_bytes() == b"old"
    _no_staging(tmp_path)
