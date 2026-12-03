"""End-to-end OHLCV publication and failure atomicity on local synthetic tapes."""
from datetime import date, datetime, timezone
import hashlib
import importlib

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import GeneratorIdentity, SourceChangedError
from DestinyResearch.data.derived.ohlcv_metadata import read_ohlcv_footer
from DestinyResearch.data.derived.ohlcv_validation import OHLCVSourceIntegrityError
from DestinyResearch.data.derived.schemas import OHLCV_SCHEMA, TRADES_SCHEMA
from DestinyResearch.data.paths import ohlcv_partition_path, partition_path

builder = importlib.import_module("DestinyResearch.data.derived.build_ohlcv")
atomic = importlib.import_module("DestinyResearch.data.common.atomic")
DAY = "2025-10-01"
NEXT = "2025-10-02"
D = (date(2025, 10, 1) - date(1970, 1, 1)).days * 86_400_000_000_000


@pytest.fixture
def identity(monkeypatch):
    value = GeneratorIdentity("1.0.0", "a"*40)
    monkeypatch.setattr(builder, "resolve_git_identity", lambda *a, **k: value)
    return value


def tape(root, day, rows, *, contract="ESZ25", bad_volume=False):
    path = partition_path("trades", contract, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    data = [dict(ts_event=event, ts_recv=event, price=price, size=size, side=side,
                 order_id=0, flags=flags, norm_flags=0, sequence=0, subsequence=0,
                 publisher_id=1, instrument_id=1, source_row_index=i)
            for i, (event,price,size,side,flags) in enumerate(rows)]
    metadata = {
        "destiny.dataset": "trades", "destiny.schema_version": "1.0.0",
        "destiny.contract_version": "1.0.0", "destiny.source.dataset": "mbo",
        "destiny.source.path": partition_path("mbo", contract, day, root).relative_to(root).as_posix(),
        "destiny.source.sha256": "c"*64, "destiny.source.size_bytes": "100",
        "destiny.source.mtime_ns": "1", "destiny.source.row_count": str(len(rows)),
        "destiny.generator.version": "1.0.0", "destiny.generator.git_commit": "a"*40,
        "destiny.generated_at_utc": datetime(2026,12,3,tzinfo=timezone.utc).isoformat(),
        "destiny.trade_count": str(len(rows)),
        "destiny.trade_volume": str(sum(row[2] for row in rows)+int(bad_volume)),
    }
    table = pa.Table.from_pylist(data, schema=TRADES_SCHEMA)
    pq.write_table(table.replace_schema_metadata(metadata), path,
                   row_group_size=1, write_page_checksum=True)
    return path


def sources(root):
    a = tape(root, DAY, [(D+2, 10, 3, "BID", 0), (D+1, -4, 2, "ASK", 0)])
    b = tape(root, NEXT, [(D+1, 7, 1, "NONE", 0),
                          (D+86_400_000_000_000, 99, 1, "BID", 0)])
    return a, b


def build(root, **kwargs):
    args = dict(source_dates=[DAY, NEXT], batch_size=1, data_root=root)
    args.update(kwargs)
    return builder.build_ohlcv_partition("ESZ25", DAY, "1s", **args)


def no_staging(root):
    assert not list(root.rglob("*.tmp"))


def test_success_idempotence_and_overwrite(tmp_path, identity):
    a,b = sources(tmp_path)
    before = [p.read_bytes() for p in (a,b)]
    first = build(tmp_path)
    with pq.ParquetFile(first.destination_path) as reader:
        rows = reader.read().to_pylist()
        assert reader.schema_arrow.equals(OHLCV_SCHEMA, check_metadata=False)
        footer = read_ohlcv_footer(reader.metadata, contract="ESZ25", utc_date=DAY, interval="1s")
    assert len(rows) == first.bar_count == 1
    assert (rows[0]["open"], rows[0]["close"], rows[0]["volume"],
            rows[0]["vwap"], rows[0]["price_size_sum"]) == (-4,10,6,5,29)
    assert first.dependencies_sha256 == footer.manifest.sha256
    assert [d.sha256 for d in first.dependencies] == [hashlib.sha256(x).hexdigest() for x in before]
    assert first.stats.target.count == 3 and first.stats.scanned.count == 4
    old = first.destination_path.read_bytes()
    with pytest.raises(FileExistsError):
        build(tmp_path)
    assert first.destination_path.read_bytes() == old
    second = build(tmp_path, source_dates=[NEXT, DAY], batch_size=100000, overwrite=True,
                   expected_dependencies=first.dependencies)
    # Read physical columns only, without Hive partition inference.
    with pq.ParquetFile(second.destination_path) as reader:
        assert reader.read().to_pylist() == rows
    assert second.dependencies_sha256 == first.dependencies_sha256
    assert [p.read_bytes() for p in (a,b)] == before
    assert second.output_size_bytes == second.destination_path.stat().st_size
    no_staging(tmp_path)


@pytest.mark.parametrize("rows", [[], [(D+1, 5, 0, "BID", 0)],
                                  [(D+1, 5, 1, "BID", 32)]])
def test_empty_expected_partition(tmp_path, identity, rows):
    tape(tmp_path, DAY, rows)
    result = build(tmp_path, source_dates=[DAY])
    assert result.bar_count == 0
    assert pq.read_schema(result.destination_path).equals(OHLCV_SCHEMA, check_metadata=False)
    assert pq.read_metadata(result.destination_path).num_rows == 0
    no_staging(tmp_path)


@pytest.mark.parametrize("fault", ["write", "close", "metadata", "validation", "source_mutation",
                                    "replace", "git", "changed_destination"])
@pytest.mark.parametrize("existing", [False, True])
def test_failure_preserves_destination(tmp_path, identity, monkeypatch, fault, existing):
    a,b = sources(tmp_path)
    dest = ohlcv_partition_path("ESZ25", DAY, "1s", tmp_path)
    old = b"previous destination"
    if existing:
        dest.parent.mkdir(parents=True)
        dest.write_bytes(old)

    def fail(*a, **kw):
        raise RuntimeError("injected failure")

    if fault in ("write", "close", "metadata"):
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
        monkeypatch.setattr(builder, "validate_staged_ohlcv", fail)
    elif fault == "replace":
        monkeypatch.setattr(atomic.os, "replace", fail)
    elif fault == "git":
        identities = iter([identity, GeneratorIdentity("1.0.0", "d"*40)])
        monkeypatch.setattr(builder, "resolve_git_identity", lambda *a, **k: next(identities))
    else:
        validate = builder.validate_staged_ohlcv
        def mutate(*args, **kwargs):
            result = validate(*args, **kwargs)
            if fault == "source_mutation":
                a.write_bytes(a.read_bytes()+b"changed")
            else:
                dest.write_bytes(b"external writer")
            return result
        monkeypatch.setattr(builder, "validate_staged_ohlcv", mutate)
    with pytest.raises((RuntimeError, ValueError)):
        build(tmp_path, overwrite=existing)
    if fault == "changed_destination":
        assert dest.read_bytes() == b"external writer"
    elif existing:
        assert dest.read_bytes() == old
    else:
        assert not dest.exists()
    no_staging(tmp_path)


def test_missing_duplicate_unrelated_and_invalid_sources(tmp_path, identity):
    a,b = sources(tmp_path)
    dest = ohlcv_partition_path("ESZ25", DAY, "1s", tmp_path)
    with pytest.raises(ValueError, match="Duplicate"):
        build(tmp_path, source_dates=[DAY, DAY])
    with pytest.raises(FileNotFoundError):
        build(tmp_path, source_dates=[DAY, "2025-10-03"])
    unrelated = tape(tmp_path, "2025-10-03", [(D+2*86_400_000_000_000, 5, 1, "BID", 0)])
    with pytest.raises(OHLCVSourceIntegrityError, match="overlapping"):
        build(tmp_path, source_dates=[DAY, "2025-10-03"])
    b.write_bytes(b"not parquet")
    with pytest.raises((pa.ArrowException, ValueError)):
        build(tmp_path)
    assert not dest.exists()
    no_staging(tmp_path)


def test_tape_footer_volume_mismatch_blocks(tmp_path, identity):
    tape(tmp_path, DAY, [(D+1, 5, 1, "BID", 0)], bad_volume=True)
    with pytest.raises(OHLCVSourceIntegrityError, match="volume"):
        build(tmp_path, source_dates=[DAY])
    assert not ohlcv_partition_path("ESZ25", DAY, "1s", tmp_path).exists()
    no_staging(tmp_path)


def test_no_fabricated_date_with_only_conservative_overlap(tmp_path, identity):
    # The min/max range overlaps DAY, but neither a physical anchor nor an
    # actual event exists on DAY; this is not an expected empty partition.
    tape(tmp_path, NEXT, [(D-1, 5, 1, "BID", 0),
                          (D+86_400_000_000_000, 5, 1, "BID", 0)])
    with pytest.raises(OHLCVSourceIntegrityError, match="no physical anchor"):
        build(tmp_path, source_dates=[NEXT])
    assert not ohlcv_partition_path("ESZ25", DAY, "1s", tmp_path).exists()
    no_staging(tmp_path)


def test_approved_dependency_revision_changed(tmp_path, identity):
    a,b = sources(tmp_path)
    first = build(tmp_path)
    before = first.destination_path.read_bytes()
    tape(tmp_path, NEXT, [(D+1, 20, 1, "BID", 0)])
    with pytest.raises(builder.BuildPreconditionError, match="approved"):
        build(tmp_path, overwrite=True, expected_dependencies=first.dependencies)
    assert first.destination_path.read_bytes() == before
    no_staging(tmp_path)


def test_reader_close_failure_blocks_publication(tmp_path, identity, monkeypatch):
    sources(tmp_path)
    real = pq.ParquetFile
    class FaultReader:
        def __init__(self, *a, **kw):
            self.reader = real(*a, **kw)
        def __getattr__(self, name):
            return getattr(self.reader, name)
        def close(self):
            self.reader.close()
            raise RuntimeError("injected reader close failure")
    monkeypatch.setattr(builder.pq, "ParquetFile", FaultReader)
    with pytest.raises(RuntimeError, match="reader close"):
        build(tmp_path)
    assert not ohlcv_partition_path("ESZ25", DAY, "1s", tmp_path).exists()
    no_staging(tmp_path)


@pytest.mark.parametrize("existing", [False, True])
def test_staged_mutation_after_validation_blocks_publication(tmp_path, identity, monkeypatch, existing):
    sources(tmp_path)
    dest = ohlcv_partition_path("ESZ25", DAY, "1s", tmp_path)
    old = b"previous destination"
    if existing:
        dest.parent.mkdir(parents=True)
        dest.write_bytes(old)
    validate = builder.validate_staged_ohlcv

    def mutate(inputs, staged_path, **kwargs):
        result = validate(inputs, staged_path, **kwargs)
        staged_path.write_bytes(b"modified after successful validation")
        return result

    monkeypatch.setattr(builder, "validate_staged_ohlcv", mutate)
    with pytest.raises(builder.BuildPreconditionError, match="Staged OHLCV file changed"):
        build(tmp_path, overwrite=existing)
    if existing:
        assert dest.read_bytes() == old
    else:
        assert not dest.exists()
    no_staging(tmp_path)
