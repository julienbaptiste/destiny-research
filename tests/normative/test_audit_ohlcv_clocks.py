"""Clock audit: exact cutoff boundaries, overlapping reasons and provider semantics."""
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.paths import partition_path
from test_ohlcv_freshness import tape, CONTRACT, DAY, NEXT, D

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"validation"))
from diagnose_ohlcv_corpus import diagnose
from audit_ohlcv_clocks import audit


def _rewrite(path, columns, *, destination=None, source_path=None):
    """Keep the physical schema and update the exact synthetic footer totals."""
    with pq.ParquetFile(path) as reader:
        table = reader.read()
        footer = {k:v for k,v in reader.metadata.metadata.items() if k.startswith(b"destiny.")}
    for name,values in columns.items():
        field = table.schema.field(name)
        table = table.set_column(table.schema.get_field_index(name),field,
                                 pa.array(values,type=field.type))
    footer[b"destiny.trade_volume"] = str(sum(table["size"].to_pylist())).encode()
    if source_path is not None:
        footer[b"destiny.source.path"] = source_path.encode()
    out = destination or path
    out.parent.mkdir(parents=True,exist_ok=True)
    pq.write_table(table.replace_schema_metadata(footer),out,write_page_checksum=True)
    if out != path:
        path.unlink()


def _snapshot(root):
    return {p.relative_to(root):(p.read_bytes(),p.stat().st_mtime_ns)
            for p in root.rglob("*") if p.is_file()}


def test_exact_grace_periods_and_multisource_bars(tmp_path):
    end = D+10**9
    path = tape(tmp_path,DAY,[end-1,*[D+i for i in range(2,11)]])
    _rewrite(path,dict(
        ts_recv=[end,end+100_000,end+1_000_000,D+3,0,D+6,D+7,D+8,D+9,D+10],
        flags=[0,0,0,0,0,8,32,32,0,0],
        norm_flags=[0,0,0,0,0,0,0,0,0,4],
        size=[1,2,3,1,1,1,1,0,1,1],
        price=[10]*8+[2**63-1,10],
    ))
    # Same contract/UTC bar from another physical tape: distinct bars must
    # not be counted separately just because the physical files differ.
    tape(tmp_path,NEXT,[D+11,end+1])
    manifest = diagnose(tmp_path,baselines=((CONTRACT,DAY,10),(CONTRACT,NEXT,2)))
    assert manifest["status"]=="PASS",manifest
    before = _snapshot(tmp_path)
    report = audit(tmp_path,manifest)
    assert report["status"]=="PASS",report.get("error")
    p = report["by_provider"]["databento"]
    assert p["population"]["target"]=={"count":12,"volume":14}
    assert p["population"]["eligible"]=={"count":9,"volume":12}
    assert p["population"]["excluded"]=={"count":3,"volume":2}
    assert p["population"]["excluded_snapshot"]=={"count":2,"volume":1}
    assert p["population"]["excluded_zero_size"]=={"count":1,"volume":0}
    assert p["population"]["reliable"]=={"count":6,"volume":9}
    assert p["population"]["unreliable"]=={"count":3,"volume":3}
    assert p["population"]["eligible_coarse_event_flag"]["count"]==1
    assert p["clock_delta"]["count"]==6
    assert p["clock_delta"]["min"]==0 and p["clock_delta"]["p50"]==0
    assert p["clock_delta"]["max"]==1_000_999_997
    second = p["intervals"]["1s"]
    assert second["bars"]==2 and second["bars_with_reliable_prints"]==2
    for grace,count,volume in ((0,3,6),(100_000,2,5),(1_000_000,1,3),(10_000_000,0,0)):
        row = second["cutoffs"][str(grace)]
        assert (row["count"],row["volume"],row["affected_bars"])==(count,volume,int(count>0))
    assert second["cutoffs"]["0"]["bar_fraction_reliable"]==0.5
    assert p["intervals"]["1m"]["cutoffs"]["0"]["count"]==0
    assert p["intervals"]["1d"]["cutoffs"]["0"]["count"]==0
    assert report["by_product"]["ES"]==p
    assert _snapshot(tmp_path)==before and not (tmp_path/"audits").exists()


def test_hkex_signed_descriptive_clock_is_not_capture(tmp_path):
    path = tape(tmp_path,DAY,[D+1,D+2,D+3,D+4])
    contract = "HSIZ25"
    target = partition_path("trades",contract,DAY,tmp_path)
    upstream = partition_path("mbo",contract,DAY,tmp_path).relative_to(tmp_path).as_posix()
    _rewrite(path,dict(ts_recv=[D,D+2,D+9,0],norm_flags=[4]*4),
             destination=target,source_path=upstream)
    manifest = diagnose(tmp_path,baselines=((contract,DAY,4),))
    assert manifest["status"]=="PASS",manifest
    report = audit(tmp_path,manifest)
    assert report["status"]=="PASS",report.get("error")
    p = report["by_provider"]["HKEX"]
    assert p["population"]["reliable"]["count"]==0
    assert p["population"]["unreliable"]["count"]==4
    assert p["population"]["eligible_zero_recv"]["count"]==1
    assert p["clock_delta"]["population"]=="eligible_nonzero_event_send"
    assert p["clock_delta"]["count"]==3
    assert (p["clock_delta"]["min"],p["clock_delta"]["p50"],p["clock_delta"]["max"])==(-1,0,6)
    assert all(v["cutoffs"] is None and v["bars_with_reliable_prints"]==0
               for v in p["intervals"].values())


def test_empty_population_and_changed_manifest(tmp_path):
    tape(tmp_path,DAY,[])
    manifest = diagnose(tmp_path,baselines=((CONTRACT,DAY,0),))
    assert manifest["status"]=="PASS",manifest
    report = audit(tmp_path,manifest)
    assert report["status"]=="PASS",report.get("error")
    p = report["by_provider"]["databento"]
    assert p["clock_delta"]["count"]==0 and p["clock_delta"]["p99"] is None
    assert p["intervals"]["1s"]["cutoffs"]["0"]["print_fraction_reliable"] is None
    tape(tmp_path,DAY,[D])
    report = audit(tmp_path,manifest)
    assert report["status"]=="FAIL" and "corpus totals" in report["error"]
