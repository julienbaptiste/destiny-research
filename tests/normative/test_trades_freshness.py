"""Normative footer, revision, compatibility and reconciliation decisions."""
import hashlib
import importlib
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived.freshness import inspect_trades_partition
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA


CONTRACT, DAY = "ESZ25", "20251001"
builder = importlib.import_module("DestinyResearch.data.derived.build_trades")
freshness = importlib.import_module("DestinyResearch.data.derived.freshness")


@pytest.fixture
def pair(tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.0", "a" * 40))
    source = partition_path("mbo", CONTRACT, DAY, tmp_path)
    source.parent.mkdir(parents=True)
    rows = [dict(ts_event=i, ts_recv=i, venue="CME", product="ES",
                 contract=CONTRACT, action=action, side="BID", price=100 + i,
                 size=i+1, order_id=i, flags=0, norm_flags=0, sequence=i,
                 subsequence=0, publisher_id=1, instrument_id=2)
            for i, action in enumerate(("ADD", "TRADE", "TRADE"))]
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA), source,
                   compression="NONE", use_dictionary=["venue", "product", "contract", "action", "side"])
    result = builder.build_trades_partition(CONTRACT, DAY, data_root=tmp_path)
    return source, result.destination_path


def _inspect(root, full=False):
    return inspect_trades_partition(root, CONTRACT, DAY, full=full, batch_size=1)


def _rewrite_tape(path, *, edit_metadata=None, edit_rows=None):
    with pq.ParquetFile(path) as reader:
        rows = reader.read().to_pylist()
        metadata = {k.decode(): v.decode() for k, v in reader.metadata.metadata.items()
                    if k.startswith(b"destiny.")}
    if edit_metadata is not None:
        edit_metadata(metadata)
    if edit_rows is not None:
        edit_rows(rows)
    with pq.ParquetWriter(path, TRADES_SCHEMA, write_page_checksum=True) as writer:
        writer.write_table(pa.Table.from_pylist(rows, schema=TRADES_SCHEMA))
        writer.add_key_value_metadata(metadata)


def test_quick_never_hashes_or_reads_events(tmp_path, pair, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("quick inspection must not read events or hash")

    monkeypatch.setattr(freshness, "fingerprint_source", forbidden)
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", forbidden)
    observed = _inspect(tmp_path)
    assert observed.freshness == "UNVERIFIED"
    assert observed.reason_code == "HASH_NOT_VERIFIED"
    assert observed.verified_sha256 is None


def test_full_reconciles_matching_revision(tmp_path, pair):
    result = _inspect(tmp_path, True)
    assert result.freshness == "UP_TO_DATE"
    assert result.source_status == result.destination_status == "VERIFIED"
    assert result.recorded_sha256 == result.verified_sha256
    assert (result.source_rows, result.trade_count, result.trade_volume) == (3, 2, 5)


def test_mtime_difference_is_not_staleness(tmp_path, pair):
    source, _ = pair
    info = source.stat()
    os.utime(source, ns=(info.st_atime_ns, info.st_mtime_ns + 1_000_000_000))
    assert _inspect(tmp_path).freshness == "UNVERIFIED"
    assert _inspect(tmp_path).reason_code == "SOURCE_STAT_DIFFERS"
    assert _inspect(tmp_path, True).freshness == "UP_TO_DATE"


def test_changed_hash_same_size_and_mtime(tmp_path, pair):
    source, _ = pair
    info = source.stat()
    # Change a byte in the uncompressed fixed-width price page, retaining the
    # footer, file length and mtime. The physical hash must still differ.
    price = pq.read_metadata(source).row_group(0).column(
        NORMALIZED_MBO_SCHEMA.get_field_index("price")
    )
    assert price.dictionary_page_offset is None
    position = price.data_page_offset + price.total_compressed_size - 1
    with source.open("r+b") as fh:
        fh.seek(position)
        old = fh.read(1)
        assert len(old) == 1
        fh.seek(position)
        fh.write(bytes([old[0] ^ 1]))
    os.utime(source, ns=(info.st_atime_ns, info.st_mtime_ns))
    assert source.stat().st_size == info.st_size
    assert source.stat().st_mtime_ns == info.st_mtime_ns
    assert _inspect(tmp_path).reason_code == "HASH_NOT_VERIFIED"
    assert _inspect(tmp_path).freshness == "UNVERIFIED"
    assert _inspect(tmp_path, True).freshness == "STALE"


@pytest.mark.parametrize("key,value", [
    ("destiny.schema_version", "2.0.0"),
    ("destiny.contract_version", "2.0.0"),
    ("destiny.generator.version", "1.0.1"),
])
def test_unapproved_versions_are_stale(tmp_path, pair, key, value):
    _rewrite_tape(pair[1], edit_metadata=lambda m: m.update({key: value}))
    assert _inspect(tmp_path).freshness == "STALE"


def test_reviewed_generator_version_and_unrelated_commit(tmp_path, pair, monkeypatch):
    _rewrite_tape(pair[1], edit_metadata=lambda m: m.update({
        "destiny.generator.version": "1.0.1", "destiny.generator.git_commit": "b" * 40,
    }))
    monkeypatch.setattr(freshness, "COMPATIBLE_VERSIONS",
                        freshness.COMPATIBLE_VERSIONS | {("1.0.0", "1.0.0", "1.0.1")})
    assert _inspect(tmp_path, True).freshness == "UP_TO_DATE"


@pytest.mark.parametrize("key,value", [
    ("destiny.source.sha256", "bad"),
    ("destiny.source.path", "../foreign.parquet"),
    ("destiny.trade_count", "3"),
    ("destiny.trade_volume", "-1"),
    ("destiny.generator.git_commit", "short"),
    ("destiny.generated_at_utc", "2025-01-01T00:00:00"),
    ("destiny.contract_version", "bad"),
    ("destiny.source.row_count", "18446744073709551616"),
    ("destiny.dataset", "mbo"),
])
def test_malformed_lineage_invalid(tmp_path, pair, key, value):
    _rewrite_tape(pair[1], edit_metadata=lambda m: m.update({key: value}))
    assert _inspect(tmp_path).freshness == "INVALID"


def test_missing_lineage_invalid(tmp_path, pair):
    _rewrite_tape(pair[1], edit_metadata=lambda m: m.pop("destiny.trade_volume"))
    assert _inspect(tmp_path).freshness == "INVALID"


def test_wrong_tape_price_with_same_count_and_volume(tmp_path, pair):
    _rewrite_tape(pair[1], edit_rows=lambda rows: rows[0].update(price=-7))
    assert _inspect(tmp_path).freshness == "UNVERIFIED"
    assert _inspect(tmp_path, True).freshness == "INVALID"


def test_source_missing_even_with_existing_tape(tmp_path, pair):
    pair[0].unlink()
    result = _inspect(tmp_path)
    assert result.freshness == "SOURCE_MISSING" and result.blocked


def test_missing_destination(tmp_path, pair):
    pair[1].unlink()
    result = _inspect(tmp_path, True)
    assert result.freshness == "MISSING" and not result.blocked


def test_corrupt_source_blocks(tmp_path, pair):
    pair[0].write_bytes(b"not parquet")
    result = _inspect(tmp_path)
    assert result.blocked and result.source_status == "INVALID"


def test_source_content_error_blocks_even_with_matching_hash(tmp_path, pair):
    source, tape = pair
    with pq.ParquetFile(source) as reader:
        rows = reader.read().to_pylist()
    rows[0]["venue"] = "HKEX"  # Non-TRADE source event, must still block.
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA), source)
    info = source.stat()
    _rewrite_tape(tape, edit_metadata=lambda m: m.update({
        "destiny.source.sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "destiny.source.size_bytes": str(info.st_size),
        "destiny.source.mtime_ns": str(info.st_mtime_ns),
    }))
    result = _inspect(tmp_path, True)
    assert result.blocked and result.source_status == "INVALID"


def test_destination_access_error_is_not_permission_to_rebuild(tmp_path, pair, monkeypatch):
    real = pq.read_metadata

    def inaccessible(path, *args, **kwargs):
        if path == pair[1]:
            raise PermissionError("injected access error")
        return real(path, *args, **kwargs)

    monkeypatch.setattr(pq, "read_metadata", inaccessible)
    result = _inspect(tmp_path)
    assert result.blocked and result.destination_status == "UNAVAILABLE"


def test_mutation_during_verification_blocks(tmp_path, pair, monkeypatch):
    real = freshness.validate_staged_trades

    def mutate(*args, **kwargs):
        validated = real(*args, **kwargs)
        with pair[1].open("ab") as fh:
            fh.write(b"changed")
        return validated

    monkeypatch.setattr(freshness, "validate_staged_trades", mutate)
    result = _inspect(tmp_path, True)
    assert result.blocked and result.freshness is None


def test_destination_symlink_blocks(tmp_path, pair):
    dest = pair[1]
    dest.unlink()
    dest.symlink_to(pair[0])
    result = _inspect(tmp_path)
    assert result.blocked and result.reason_code == "DESTINATION_PATH_ERROR"


@pytest.mark.parametrize("mode,verification,expected", [
    ("missing", None, "SKIP"), ("stale", None, "SKIP"),
    ("stale", "quick", "VERIFY"), ("force", None, "REBUILD"),
])
def test_planner_integration_with_existing_tape(tmp_path, pair, mode, verification, expected):
    import DestinyResearch as dr

    plan = dr.plan_trades(contracts=[CONTRACT], date=DAY, mode=mode,
                          verification=verification, data_root=tmp_path)
    assert plan.partitions["action"].to_pylist() == [expected]
    assert plan.executable == (expected != "VERIFY")
    if mode == "stale" and verification is None:
        assert plan.partitions["freshness"].to_pylist() == ["UP_TO_DATE"]
