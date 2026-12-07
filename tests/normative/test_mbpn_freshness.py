"""RD.2.B.1/B.2: depth identity, freshness and exact replay verification."""
import hashlib
import json
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.paths import (
    check_mbpn_depth, mbpn_partition_path, partition_path,
)
from DestinyResearch.data.derived import build_mbpn as builder
from DestinyResearch.data.derived import mbpn_freshness as freshness
from DestinyResearch.data.derived.mbpn_core import mbpn_schema
from DestinyResearch.data.common.lineage import GeneratorIdentity
from test_diagnose_mbpn_inputs import CONTRACT, DAY, event, write_mbo
from test_mbpn_core import deep_events


def inspect(root, depth=5, full=False):
    return freshness.inspect_mbpn_partition(root, CONTRACT, DAY, depth,
                                            full=full, batch_size=3)


@pytest.fixture
def pair(tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "_identity", lambda: GeneratorIdentity("1.0.0", "a"*40))
    source = write_mbo(tmp_path, deep_events())
    result = builder.build_mbpn_partition(CONTRACT, DAY, 5, data_root=tmp_path,
                                          read_batch_size=4, write_batch_size=7)
    return source, result.destination_path


def rewrite(path, *, edit_meta=None, edit_rows=None, depth=5):
    """Preserve valid lineage and checksums unless the test explicitly edits them."""
    with pq.ParquetFile(path) as reader:
        rows = reader.read().to_pylist()
        metadata = {k.decode(): v.decode() for k, v in reader.metadata.metadata.items()
                    if k.startswith(b"destiny.")}
    if edit_meta:
        edit_meta(metadata)
    if edit_rows:
        edit_rows(rows)
    with pq.ParquetWriter(path, mbpn_schema(depth), write_page_checksum=True) as writer:
        writer.write_table(pa.Table.from_pylist(rows, schema=mbpn_schema(depth)),
                           row_group_size=4)
        writer.add_key_value_metadata(metadata)


@pytest.mark.parametrize("depth", [1, 5, 10])
def test_depth_paths_are_disjoint(tmp_path, depth):
    legacy = partition_path("mbp1", CONTRACT, DAY, tmp_path)
    target = mbpn_partition_path(CONTRACT, DAY, depth, tmp_path)
    assert target.relative_to(tmp_path).as_posix() == (
        f"reconstructed/depth={depth}/provider=databento/venue=CME/product=ES/"
        f"contract=ESZ25/year=2025/month=10/ESZ25_20251001_mbp{depth}.parquet")
    assert target != legacy
    assert target == mbpn_partition_path(CONTRACT, "20251001", depth, tmp_path)


@pytest.mark.parametrize("depth", [None, True, 0, 2, 11, "5", 5.0])
def test_unsupported_depth(depth):
    with pytest.raises(ValueError):
        check_mbpn_depth(depth)


def test_quick_only_footer(tmp_path, pair, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("Quick inspection must not decode or hash")
    monkeypatch.setattr(freshness, "fingerprint_source", forbidden)
    monkeypatch.setattr(pq.ParquetFile, "iter_batches", forbidden)
    result = inspect(tmp_path)
    assert result.freshness == "UNVERIFIED"
    assert result.reason_code == "HASH_NOT_VERIFIED"
    assert result.verified_sha256 is None


def test_full_checks_all_columns_across_batch_boundaries(tmp_path, pair):
    before = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in pair}
    result = inspect(tmp_path, full=True)
    assert result.freshness == "UP_TO_DATE", result
    assert result.source_status == result.destination_status == "VERIFIED"
    assert result.recorded_sha256 == result.verified_sha256
    assert result.source_rows == len(deep_events())
    assert result.snapshots == pq.read_metadata(pair[1]).num_rows
    assert before == {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in pair}


def test_mtime_only_change_is_not_stale(tmp_path, pair):
    source, _ = pair
    st = source.stat()
    os.utime(source, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    assert inspect(tmp_path).reason_code == "SOURCE_STAT_DIFFERS"
    assert inspect(tmp_path, full=True).freshness == "UP_TO_DATE"


def test_changed_source_is_stale(tmp_path, pair):
    write_mbo(tmp_path, [event("ADD")])
    result = inspect(tmp_path, full=True)
    assert result.freshness == "STALE"
    assert result.reason_code == "SOURCE_HASH_DIFFERS"


def test_changed_deep_value_detected_despite_valid_footer(tmp_path, pair):
    def edit(rows):
        # Alter a level size beyond L1 without changing ordering, null masks
        # or row count. A structural-only check would accept this.
        row = next(r for r in rows if r["bid_sz_04"] is not None)
        row["bid_sz_04"] += 1
    rewrite(pair[1], edit_rows=edit)
    assert inspect(tmp_path).freshness == "UNVERIFIED"
    assert inspect(tmp_path, full=True).freshness == "INVALID"


@pytest.mark.parametrize("key,value", [
    ("destiny.depth", "10"),
    ("destiny.source.path", "../foreign.parquet"),
    ("destiny.source.sha256", "bad"),
    ("destiny.source.row_count", "18446744073709551616"),
    ("destiny.generated_at_utc", "2026-01-01T00:00:00"),
    ("destiny.generator.git_commit", "short"),
    ("destiny.snapshot_count", "0"),
    ("destiny.quality_counters", "{}"),
])
def test_invalid_footer(tmp_path, pair, key, value):
    rewrite(pair[1], edit_meta=lambda m: m.update({key: value}))
    assert inspect(tmp_path).freshness == "INVALID"


def test_counter_corruption_detected_even_if_footer_plausible(tmp_path, pair):
    def edit(m):
        counters = json.loads(m["destiny.quality_counters"])
        counters["orphan_cancel"] += 1
        m["destiny.quality_counters"] = json.dumps(counters, sort_keys=True,
                                                   separators=(",", ":"))
    rewrite(pair[1], edit_meta=edit)
    assert inspect(tmp_path).freshness == "UNVERIFIED"
    assert inspect(tmp_path, full=True).freshness == "INVALID"


def test_incompatible_version_is_stale_and_git_commit_is_not(tmp_path, pair):
    rewrite(pair[1], edit_meta=lambda m: m.update({"destiny.generator.git_commit": "b"*40}))
    assert inspect(tmp_path, full=True).freshness == "UP_TO_DATE"
    rewrite(pair[1], edit_meta=lambda m: m.update({"destiny.generator.version": "1.0.1"}))
    assert inspect(tmp_path).freshness == "STALE"


def test_unrequested_depth_is_missing_not_legacy_fallback(tmp_path, pair):
    legacy = partition_path("mbp1", CONTRACT, DAY, tmp_path)
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_bytes(b"legacy reference")
    assert inspect(tmp_path, 1, True).freshness == "MISSING"
    assert inspect(tmp_path, 10, True).freshness == "MISSING"
    assert legacy.read_bytes() == b"legacy reference"


def test_missing_or_corrupt_source_blocks(tmp_path, pair):
    pair[0].write_bytes(b"not parquet")
    result = inspect(tmp_path)
    assert result.blocked and result.source_status == "INVALID"
    pair[0].unlink()
    result = inspect(tmp_path)
    assert result.blocked and result.freshness == "SOURCE_MISSING"


def test_unsafe_destination_blocks(tmp_path, pair):
    pair[1].unlink()
    pair[1].symlink_to(pair[0])
    result = inspect(tmp_path)
    assert result.blocked and result.reason_code == "DESTINATION_PATH_ERROR"


def test_source_event_error_blocks_with_matching_revision(tmp_path, pair):
    # Keep identical source row count so only the exact replay finds the error.
    events = deep_events()
    events[1] = dict(events[0])
    source = write_mbo(tmp_path, events)
    st = source.stat()
    rewrite(pair[1], edit_meta=lambda m: m.update({
        "destiny.source.sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "destiny.source.size_bytes": str(st.st_size),
        "destiny.source.mtime_ns": str(st.st_mtime_ns),
    }))
    result = inspect(tmp_path, full=True)
    assert result.blocked and result.source_status == "INVALID"


def test_destination_change_during_verification_blocks(tmp_path, pair, monkeypatch):
    real = freshness._compare_exact
    def changed(*args, **kwargs):
        real(*args, **kwargs)
        with pair[1].open("ab") as fh:
            fh.write(b"changed")
    monkeypatch.setattr(freshness, "_compare_exact", changed)
    result = inspect(tmp_path, full=True)
    assert result.blocked and result.freshness is None


def test_empty_source_and_output_verify(tmp_path, monkeypatch):
    monkeypatch.setattr(builder, "_identity", lambda: GeneratorIdentity("1.0.0", "a"*40))
    write_mbo(tmp_path, [])
    builder.build_mbpn_partition(CONTRACT, DAY, 10, data_root=tmp_path)
    result = inspect(tmp_path, 10, True)
    assert result.freshness == "UP_TO_DATE"
    assert result.source_rows == result.snapshots == 0
