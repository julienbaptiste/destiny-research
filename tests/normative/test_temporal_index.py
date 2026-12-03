"""Temporal discovery, cache refresh, and failure-atomic persistence fixtures."""
from datetime import date, datetime, timezone
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import SourceChangedError
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.derived.temporal_index import (
    publish_temporal_index, refresh_temporal_index,
)
from DestinyResearch.data.paths import partition_path

DAY = date(2025,10,1)
D = (DAY-date(1970,1,1)).days*86_400_000_000_000
N = 86_400_000_000_000
CONTRACT = "ESZ25"


def tape(root, day, events):
    path = partition_path("trades", CONTRACT, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    # All rows deliberately excluded by OHLCV eligibility: temporal coverage
    # must still observe every timestamp, including distant UTC dates.
    rows = [dict(ts_event=e, ts_recv=e, price=2**63-1, size=0, side="NONE",
                 order_id=0, flags=32, norm_flags=0, sequence=0, subsequence=0,
                 publisher_id=1, instrument_id=1, source_row_index=i)
            for i,e in enumerate(events)]
    metadata = {
        "destiny.dataset":"trades", "destiny.schema_version":"1.0.0",
        "destiny.contract_version":"1.0.0", "destiny.source.dataset":"mbo",
        "destiny.source.path":partition_path("mbo",CONTRACT,day,root).relative_to(root).as_posix(),
        "destiny.source.sha256":"a"*64, "destiny.source.size_bytes":"1",
        "destiny.source.mtime_ns":"0", "destiny.source.row_count":str(len(rows)),
        "destiny.generator.version":"1.0.0", "destiny.generator.git_commit":"b"*40,
        "destiny.generated_at_utc":datetime.now(timezone.utc).isoformat(),
        "destiny.trade_count":str(len(rows)), "destiny.trade_volume":"0",
    }
    pq.write_table(pa.Table.from_pylist(rows,schema=TRADES_SCHEMA).replace_schema_metadata(metadata),
                   path, row_group_size=1, write_page_checksum=True)
    return path


def test_exact_dates_conservative_overlap_and_empty_anchor(tmp_path):
    tape(tmp_path,"2025-09-20",[D+3*N,D-1,D,D+3*N])
    tape(tmp_path,"2025-10-02",[])
    index = refresh_temporal_index(data_root=tmp_path,batch_size=1)
    assert index.discovery_complete and not index.issues
    assert index.expected_dates(CONTRACT) == tuple(map(date.fromisoformat,[
        "2025-09-20","2025-09-30","2025-10-01","2025-10-02","2025-10-04"]))
    assert [e.dependency.physical_date for e in index.resolve(CONTRACT,"2025-10-02")] == [
        "2025-09-20","2025-10-02"]
    assert index.resolve(CONTRACT,"2025-10-03") == ()
    assert not (tmp_path/"audits").exists()
    path = publish_temporal_index(index)
    assert path.is_file()
    quick = refresh_temporal_index(data_root=tmp_path,verification="quick")
    assert all(e.verification_status=="STAT_MATCH" for e in quick.entries)
    assert quick.expected_dates(CONTRACT)==index.expected_dates(CONTRACT)
    with pytest.raises(ValueError,match="complete full"):
        publish_temporal_index(quick)
    assert refresh_temporal_index(data_root=tmp_path).entries == index.entries


def test_mtime_only_new_revision_and_missing_evidence(tmp_path):
    path = tape(tmp_path,"2025-10-01",[D])
    initial = refresh_temporal_index(data_root=tmp_path)
    publish_temporal_index(initial)
    before = path.stat()
    os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns+1000000))
    refreshed = refresh_temporal_index(data_root=tmp_path,verification="quick")
    assert refreshed.entries[0].verification_status=="HASH_VERIFIED"
    assert refreshed.entries[0].dependency.sha256==initial.entries[0].dependency.sha256
    tape(tmp_path,"2025-10-01",[D+10*N])
    changed = refresh_temporal_index(data_root=tmp_path)
    assert changed.entries[0].dependency.sha256!=initial.entries[0].dependency.sha256
    assert date(2025,10,11) in changed.expected_dates(CONTRACT)
    publish_temporal_index(changed)
    path.unlink()
    missing = refresh_temporal_index(data_root=tmp_path)
    assert missing.entries[0].verification_status=="MISSING"
    with pytest.raises(FileNotFoundError):
        missing.resolve(CONTRACT,"2025-10-11")
    publish_temporal_index(missing)
    assert refresh_temporal_index(data_root=tmp_path).entries==missing.entries


def test_corrupt_source_blocks_contract_and_persistence(tmp_path):
    path=tape(tmp_path,"2025-10-01",[D])
    path.write_bytes(b"not parquet")
    index=refresh_temporal_index(data_root=tmp_path)
    assert index.issues[0].code=="SOURCE_INVALID"
    with pytest.raises(ValueError,match="Incomplete"):
        index.resolve(CONTRACT,DAY)
    with pytest.raises(ValueError,match="complete full"):
        publish_temporal_index(index)


def test_noncanonical_path_and_symlink_block_discovery(tmp_path):
    path=tape(tmp_path,"2025-10-01",[D])
    bad=path.with_name("bad.parquet")
    bad.write_bytes(path.read_bytes())
    index=refresh_temporal_index(data_root=tmp_path)
    assert not index.discovery_complete
    bad.unlink()
    bad.symlink_to(path)
    assert not refresh_temporal_index(data_root=tmp_path).discovery_complete


def test_snapshot_change_blocks_atomic_publish(tmp_path):
    tape(tmp_path,"2025-10-01",[D])
    initial=refresh_temporal_index(data_root=tmp_path)
    index_path=publish_temporal_index(initial)
    old=index_path.read_bytes()
    refreshed=refresh_temporal_index(data_root=tmp_path)
    tape(tmp_path,"2025-10-02",[D+N])
    with pytest.raises(SourceChangedError,match="inventory changed"):
        publish_temporal_index(refreshed)
    assert index_path.read_bytes()==old
    assert not list(tmp_path.rglob("*.tmp"))


def test_corrupt_cache_fails_closed(tmp_path):
    tape(tmp_path,"2025-10-01",[D])
    path=publish_temporal_index(refresh_temporal_index(data_root=tmp_path))
    path.write_bytes(b"corrupt")
    with pytest.raises((ValueError,pa.ArrowException)):
        refresh_temporal_index(data_root=tmp_path)
