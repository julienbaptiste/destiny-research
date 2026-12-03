"""C.5 regression gate on synthetic multi-source and unmaterialized targets."""
from pathlib import Path
import copy
import sys

import pytest

from test_qualify_ohlcv import sample
from test_ohlcv_freshness import tape, CONTRACT, DAY, NEXT

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"validation"))
from diagnose_ohlcv_corpus import diagnose
from audit_ohlcv_clocks import audit
from run_ohlcv_campaign import campaign
from qualify_ohlcv_regression import qualify
from DestinyResearch.data.paths import partition_path


@pytest.fixture
def evidence(sample):
    root,_ = sample
    # Keep one known empty anchor outside the approved canaries. Its three
    # missing outputs must be projected, but never materialized by C.5.
    tape(root,"2025-11-15",[])
    manifest = diagnose(root,baselines=((CONTRACT,DAY,1),(CONTRACT,NEXT,1)),batch_size=1)
    assert manifest["status"]=="PASS",manifest
    previous = campaign(root,manifest,mode="generate",batch_size=1,approve=lambda token:token)
    assert previous["status"]=="PASS",previous
    clocks = audit(root,manifest)
    assert clocks["status"]=="PASS",clocks
    return root,manifest,previous,clocks


def snapshot(root):
    return {p.relative_to(root):(p.read_bytes(),p.stat().st_ino,p.stat().st_mtime_ns)
            for p in (root/"derived"/"ohlcv").rglob("*.parquet")}


def test_read_only_projection_and_actual_skip_execution(evidence):
    root,manifest,previous,clocks = evidence
    before = snapshot(root)
    read_only = qualify(*evidence,batch_size=1)
    assert read_only["status"]=="PASS",read_only
    assert read_only["historical_plan"]["actions"]=={"SKIP":6,"BUILD":3}
    assert read_only["historical_plan"]["executed"] is False
    assert read_only["actual_skip_count"]==0 and not read_only["skip_runs"]
    assert snapshot(root)==before
    approvals = []
    def approve(token):
        approvals.append(token)
        return token
    report = qualify(*evidence,batch_size=1,execute_skips=True,approve=approve)
    assert report["status"]=="PASS",report
    assert len(approvals)==1 and report["approval"]["accepted"]
    assert report["actual_skip_count"]==report["unchanged_outputs"]==6
    assert report["qualified_counts"]=={"PASS":6}
    assert len(report["skip_runs"])==2 and len(report["public_reads"])==6
    assert report["historical_expectations"]["bars_by_interval"]=={"1s":1,"1m":1,"1d":1}
    assert snapshot(root)==before
    assert not partition_path("ohlcv",CONTRACT,"2025-11-15",root,interval="1s").exists()


def test_refused_confirmation_and_baseline_hash(evidence):
    root,manifest,previous,clocks = evidence
    before = snapshot(root)
    denied = qualify(*evidence,batch_size=1,execute_skips=True,approve=lambda _: "wrong")
    assert denied["status"]=="FAIL" and not denied["approval"]["accepted"]
    assert not denied["skip_runs"] and snapshot(root)==before
    bad = copy.deepcopy(previous)
    bad["qualification"][0]["output_sha256"]="f"*64
    report = qualify(root,manifest,bad,clocks,batch_size=1)
    assert report["status"]=="FAIL" and "Physical output differs" in report["error"]
    assert snapshot(root)==before


def test_missing_canary_and_changed_revision_refuse_before_execution(evidence):
    root,manifest,previous,clocks = evidence
    bad = copy.deepcopy(clocks)
    bad["corpus_revisions_sha256"]="f"*64
    report = qualify(root,manifest,previous,bad,batch_size=1)
    assert report["status"]=="FAIL" and "revisions changed" in report["error"]
    path = partition_path("ohlcv",CONTRACT,DAY,root,interval="1s")
    path.unlink()
    report = qualify(*evidence,batch_size=1,execute_skips=True,
                     approve=lambda _:pytest.fail("Unexpected approval"))
    assert report["status"]=="FAIL" and "scope differs" in report["error"]
    assert not path.exists() and not report["skip_runs"]
