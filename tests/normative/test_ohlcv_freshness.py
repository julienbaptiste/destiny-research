"""Multi-source freshness tests, using real temporary Parquet files."""
from datetime import date, datetime, timezone
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived import build_ohlcv as builder
from DestinyResearch.data.derived.ohlcv_freshness import (
    FreshnessContext, inspect_ohlcv_partition,
)
from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.derived.temporal_index import (
    publish_temporal_index, refresh_temporal_index,
)
from DestinyResearch.data.paths import partition_path

DAY = "2025-10-01"
NEXT = "2025-10-02"
CONTRACT = "ESZ25"
N = 86_400_000_000_000
D = (date.fromisoformat(DAY)-date(1970,1,1)).days*N


@pytest.fixture(autouse=True)
def identity(monkeypatch):
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.1","a"*40))


def tape(root, day, events, *, bad_volume=False, price=10):
    path = partition_path("trades", CONTRACT, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [dict(ts_event=e, ts_recv=e, price=price, size=1, side="BID",
                 order_id=0, flags=0, norm_flags=0, sequence=0, subsequence=0,
                 publisher_id=1, instrument_id=1, source_row_index=i)
            for i,e in enumerate(events)]
    metadata = {
        "destiny.dataset":"trades", "destiny.schema_version":"1.0.0",
        "destiny.contract_version":"1.0.0", "destiny.source.dataset":"mbo",
        "destiny.source.path":partition_path("mbo",CONTRACT,day,root).relative_to(root).as_posix(),
        "destiny.source.sha256":"a"*64, "destiny.source.size_bytes":"1",
        "destiny.source.mtime_ns":"0", "destiny.source.row_count":str(len(rows)),
        "destiny.generator.version": "1.0.0", "destiny.generator.git_commit": "b"*40,
        "destiny.generated_at_utc":datetime.now(timezone.utc).isoformat(),
        "destiny.trade_count":str(len(rows)), "destiny.trade_volume":str(len(rows)+int(bad_volume)),
    }
    pq.write_table(pa.Table.from_pylist(rows,schema=TRADES_SCHEMA).replace_schema_metadata(metadata),
                   path, row_group_size=1, write_page_checksum=True)
    return path


def context(root, verification="full"):
    return FreshnessContext.from_index(refresh_temporal_index(data_root=root,verification=verification))


def inspect(root, interval="1s", day=DAY, verification="full"):
    return inspect_ohlcv_partition(context(root,verification), CONTRACT, day, interval, batch_size=1)


def build(root, interval="1s", dates=(DAY,)):
    return builder.build_ohlcv_partition(CONTRACT,DAY,interval,source_dates=dates,
                                         data_root=root,batch_size=1)


def test_missing_quick_full_and_stat_only_change(tmp_path):
    a=tape(tmp_path,DAY,[D,D+1])
    assert inspect(tmp_path).freshness=="MISSING"
    output=build(tmp_path)
    assert inspect(tmp_path,verification="quick").freshness=="UNVERIFIED"
    assert inspect(tmp_path).freshness=="UP_TO_DATE"
    original=output.destination_path.read_bytes()
    s=a.stat()
    os.utime(a,ns=(s.st_atime_ns,s.st_mtime_ns+1000000))
    after=inspect(tmp_path)
    assert after.freshness=="UP_TO_DATE" and not after.blocked
    assert after.recorded_revisions_sha256==after.current_revisions_sha256
    assert output.destination_path.read_bytes()==original
    assert not (tmp_path/"audits").exists()


@pytest.mark.parametrize("interval",["1s","1m","1d"])
def test_new_late_source_invalidates_old_output(tmp_path,interval):
    tape(tmp_path,DAY,[D])
    build(tmp_path,interval)
    tape(tmp_path,"2025-10-20",[D+1,D+19*N])
    after=inspect(tmp_path,interval)
    assert after.freshness=="STALE" and not after.blocked
    assert len(after.dependencies)==2


def test_changed_content_and_changed_overlap(tmp_path):
    tape(tmp_path,DAY,[D])
    tape(tmp_path,NEXT,[D+1,D+N])
    build(tmp_path,dates=(DAY,NEXT))
    publish_temporal_index(refresh_temporal_index(data_root=tmp_path))
    tape(tmp_path,NEXT,[D+N],price=99)
    after=inspect(tmp_path)
    assert after.freshness=="STALE" and len(after.dependencies)==1
    tape(tmp_path,DAY,[D],price=20)
    assert inspect(tmp_path).freshness=="STALE"


@pytest.mark.parametrize("persist",[False,True])
def test_missing_source_evidence_even_without_index(tmp_path,persist):
    tape(tmp_path,DAY,[D])
    b=tape(tmp_path,NEXT,[D+1])
    build(tmp_path,dates=(DAY,NEXT))
    if persist:
        publish_temporal_index(refresh_temporal_index(data_root=tmp_path))
    b.unlink()
    after=inspect(tmp_path)
    assert after.freshness=="SOURCE_MISSING" and after.blocked
    # Evidence from a different frequency must also prevent new publications.
    assert inspect(tmp_path,"1m").blocked


def test_corrupt_source_is_not_repairable_destination(tmp_path):
    a=tape(tmp_path,DAY,[D])
    build(tmp_path)
    a.write_bytes(b"bad tape")
    after=inspect(tmp_path)
    assert after.blocked and after.freshness is None


def test_corrupt_destination_footer_and_bar(tmp_path):
    tape(tmp_path,DAY,[D])
    output=build(tmp_path)
    path=output.destination_path
    with pq.ParquetFile(path) as reader:
        bars=reader.read()
        metadata=reader.metadata.metadata
    # Keep valid footer and schema but mutate a single bar field.
    index=bars.schema.get_field_index("open")
    bad=bars.set_column(index,bars.schema.field(index),pa.array([99],type=pa.int64()))
    pq.write_table(bad.replace_schema_metadata({k:v for k,v in metadata.items()
                                               if k.startswith(b"destiny.")}),path)
    after=inspect(tmp_path)
    assert after.freshness=="INVALID" and not after.blocked
    assert after.reason_code=="DESTINATION_CONTENT_INVALID"
    path.write_bytes(b"bad output")
    assert inspect(tmp_path).freshness=="INVALID"


def test_invalid_source_population_blocks_exact_verification(tmp_path):
    # A changed tape is stale; a footer-valid but unqualified tape must not
    # be assumed valid by downstream publication. Build performs full checks.
    tape(tmp_path,DAY,[D])
    build(tmp_path)
    tape(tmp_path,DAY,[D],bad_volume=True)
    assert inspect(tmp_path).freshness=="STALE"
    with pytest.raises(ValueError,match="volume"):
        builder.build_ohlcv_partition(CONTRACT,DAY,"1s",source_dates=[DAY],
                                     data_root=tmp_path,overwrite=True)


def test_no_fabricated_date_and_old_date_evidence(tmp_path):
    tape(tmp_path,DAY,[D+10*N])
    publish_temporal_index(refresh_temporal_index(data_root=tmp_path))
    tape(tmp_path,DAY,[D])
    ctx=context(tmp_path)
    assert date(2025,10,11) in ctx.target_dates(CONTRACT)
    after=inspect_ohlcv_partition(ctx,CONTRACT,"2025-10-11","1s")
    assert after.blocked and after.reason_code=="NO_EXPECTED_TARGET"


def test_changed_destination_and_source_snapshot_block(tmp_path):
    a=tape(tmp_path,DAY,[D])
    output=build(tmp_path)
    ctx=context(tmp_path)
    output.destination_path.write_bytes(b"external writer")
    assert inspect_ohlcv_partition(ctx,CONTRACT,DAY,"1s").blocked
    a.write_bytes(b"external writer")
    assert inspect_ohlcv_partition(ctx,CONTRACT,DAY,"1m").blocked
