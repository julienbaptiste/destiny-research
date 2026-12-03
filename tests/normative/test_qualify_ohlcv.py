"""Independent DuckDB/Arrow qualification and campaign gates on temporary data."""
from pathlib import Path
import sys
import copy

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import DestinyResearch as dr
from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived import build_ohlcv as builder
from DestinyResearch.data.paths import partition_path
from test_ohlcv_freshness import tape, CONTRACT, DAY, NEXT, D, N

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"validation"))
from diagnose_ohlcv_corpus import diagnose
from qualify_ohlcv import discover, verify_manifest, qualify_partition, validate_tape_rows
from run_ohlcv_campaign import campaign, check_plan


@pytest.fixture
def sample(tmp_path, monkeypatch):
    monkeypatch.setattr(builder,"resolve_git_identity",
                        lambda *a,**k: GeneratorIdentity("1.0.1","a"*40))
    # Equal timestamps across physical tapes: -2.5 -> -2 (half-even),
    # open from the earlier physical tape, close from the later tape.
    tape(tmp_path,DAY,[D],price=-3)
    tape(tmp_path,NEXT,[D],price=-2)
    manifest=diagnose(tmp_path,baselines=((CONTRACT,DAY,1),(CONTRACT,NEXT,1)),batch_size=1)
    assert manifest["status"]=="PASS",manifest.get("error")
    return tmp_path,manifest


def snapshot(root):
    return {p.relative_to(root):(p.read_bytes(),p.stat().st_mtime_ns)
            for p in root.rglob("*") if p.is_file()}


def test_discovery_only_and_manifest_tamper(sample):
    root,manifest=sample
    before=snapshot(root)
    report=campaign(root,manifest,batch_size=1)
    assert report["status"]=="PASS",report.get("error")
    assert report["independent_discovery"]["selected_partitions"]==6
    assert report["independent_discovery"]["by_product"]["ES"]["multi_contributing_keys"]==1
    assert not report["qualification"] and not report["generation_runs"]
    bad=copy.deepcopy(manifest)
    bad["canaries"][0]["dependencies"][0]["sha256"]="f"*64
    report=campaign(root,bad,batch_size=1)
    assert report["status"]=="FAIL" and "dependencies differ" in report["error"]
    assert snapshot(root)==before and not (root/"audits").exists()


def test_single_approval_generation_and_verify(sample):
    root,manifest=sample
    before=snapshot(root)
    denied=campaign(root,manifest,mode="generate",batch_size=1,approve=lambda _: "wrong")
    assert denied["status"]=="FAIL" and not denied["approval"]["accepted"]
    assert snapshot(root)==before and not (root/"audits").exists()
    approvals=[]
    def approve(token):
        approvals.append(token)
        return token
    report=campaign(root,manifest,mode="generate",batch_size=1,approve=approve)
    assert report["status"]=="PASS",report
    assert len(approvals)==1 and report["approval"]["accepted"]
    assert len(report["generation_runs"])==2 and report["qualified_counts"]=={"PASS":6}
    bars=dr.read("ohlcv",CONTRACT,date=DAY,interval="1s",data_root=root).to_pylist()
    assert len(bars)==1
    assert (bars[0]["open"],bars[0]["close"],bars[0]["vwap"])==(-3,-2,-2)
    assert dr.read("ohlcv",CONTRACT,date=NEXT,interval="1d",data_root=root).num_rows==0
    before=snapshot(root)
    verify=campaign(root,manifest,mode="verify",batch_size=1)
    assert verify["status"]=="PASS",verify
    assert snapshot(root)==before


def test_independent_comparison_detects_bar_corruption(sample):
    root,manifest=sample
    report=campaign(root,manifest,mode="generate",batch_size=1,approve=lambda token: token)
    assert report["status"]=="PASS",report
    path=partition_path("ohlcv",CONTRACT,DAY,root,interval="1s")
    with pq.ParquetFile(path) as reader:
        bars=reader.read()
        footer={k:v for k,v in reader.metadata.metadata.items() if k.startswith(b"destiny.")}
    bars=bars.set_column(bars.schema.get_field_index("open"),bars.schema.field("open"),
                        pa.array([-1],type=pa.int64()))
    pq.write_table(bars.replace_schema_metadata(footer),path)
    verify=campaign(root,manifest,mode="verify",batch_size=1)
    assert verify["status"]=="FAIL"
    failed=[r for r in verify["qualification"] if r["status"]=="FAIL"]
    assert len(failed)==1 and failed[0]["interval"]=="1s" and "field open" in failed[0]["error"]


def test_plan_scope_and_revision_guard(sample):
    root,manifest=sample
    with duckdb.connect(config={"threads":1,"memory_limit":"512MB"}) as con:
        records,_=discover(root,con,files_per_query=1)
        selected,_=verify_manifest(manifest,root,records)
    plan=dr.plan_ohlcv(contracts=[CONTRACT],date=DAY,intervals=["1s","1m","1d"],
                       mode="missing",verification="full",data_root=root)
    assert len(check_plan(plan,DAY,selected))==3
    with pytest.raises(ValueError,match="exact keys"):
        check_plan(plan,NEXT,selected)
    plan=dr.plan_ohlcv(contracts=[CONTRACT],intervals=["1s","1m","1d"],
                       mode="missing",verification="full",data_root=root)
    with pytest.raises(ValueError,match="exact keys"):
        check_plan(plan,DAY,selected)


def test_late_and_exclusion_counters(tmp_path,monkeypatch):
    monkeypatch.setattr(builder,"resolve_git_identity",
                        lambda *a,**k: GeneratorIdentity("1.0.1","a"*40))
    path=tape(tmp_path,DAY,[D+1,D+2,D+3,D+4,D+5])
    with pq.ParquetFile(path) as reader:
        table=reader.read()
        footer={k:v for k,v in reader.metadata.metadata.items() if k.startswith(b"destiny.")}
    # Eligible reliable late, eligible unreliable, excluded snapshot,
    # excluded undefined price, and overlapping zero-size + snapshot.
    for name,values in (
        ("ts_recv",[D+10**9,D,D+3,D+4,D+5]),
        ("flags",[0,0,32,0,32]),
        ("price",[10,-11,10,2**63-1,10]),
        ("size",[1,1,1,1,0]),
    ):
        field=table.schema.field(name)
        table=table.set_column(table.schema.get_field_index(name),field,pa.array(values,type=field.type))
    footer[b"destiny.trade_volume"]=b"4"
    pq.write_table(table.replace_schema_metadata(footer),path)
    manifest=diagnose(tmp_path,baselines=((CONTRACT,DAY,5),),batch_size=2)
    assert manifest["status"]=="PASS",manifest
    report=campaign(tmp_path,manifest,mode="generate",batch_size=2,approve=lambda token:token)
    assert report["status"]=="PASS",report
    results={r["interval"]:r["statistics"] for r in report["qualification"]}
    for interval,stats in results.items():
        assert stats["target"]=={"count":5,"volume":4}
        assert stats["eligible"]=={"count":2,"volume":2}
        assert stats["excluded"]=={"count":3,"volume":2}
        assert stats["excluded.snapshot"]=={"count":2,"volume":1}
        assert stats["excluded.zero_size"]=={"count":1,"volume":0}
        assert stats["n_unreliable_ts_recv"]==1
        assert stats["late"]["count"]==(1 if interval=="1s" else 0)
