"""RD.3.D historical campaign gates on a small multi-source corpus."""
import copy
import hashlib
import json
from pathlib import Path
import sys

import pytest

from test_qualify_ohlcv import sample
from test_qualify_ohlcv_regression import evidence, snapshot
from test_ohlcv_freshness import CONTRACT, DAY
from DestinyResearch.data.paths import partition_path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"validation"))
from run_ohlcv_campaign import campaign
from qualify_ohlcv_regression import qualify
from materialize_ohlcv_history import load_baselines,materialize,BASELINE_HASHES


@pytest.fixture
def historical(evidence):
    root,manifest,previous,clocks = evidence
    discovery = campaign(root,manifest,batch_size=1)
    regression = qualify(*evidence,batch_size=1,execute_skips=True,approve=lambda token:token)
    assert discovery["status"]==regression["status"]=="PASS",regression
    regression["preflight"] = {"status":"PASS"}  # Synthetic fixture, not CLI preflight.
    return root,dict(canaries=manifest,independent_discovery=discovery,campaign=previous,
                     clock_audit=clocks,regression=regression)


def test_frozen_bytes(historical,tmp_path):
    _,reports = historical
    directory = tmp_path/"baseline"
    directory.mkdir()
    hashes = {}
    for name in BASELINE_HASHES:
        path = directory/f"rd3c_{name}.json"
        raw = json.dumps(reports[name],sort_keys=True).encode()
        path.write_bytes(raw)
        hashes[name] = hashlib.sha256(raw).hexdigest()
    assert load_baselines(directory,hashes=hashes)==reports
    path = directory/"rd3c_canaries.json"
    path.write_bytes(path.read_bytes()+b"\n")
    with pytest.raises(ValueError,match="SHA mismatch"):
        load_baselines(directory,hashes=hashes)


def test_plan_only_and_confirmation(historical):
    root,reports = historical
    before = snapshot(root)
    plans = []
    report = materialize(root,reports,batch_size=1,save_plan=lambda name,p:plans.append((name,p.plan_id)))
    assert report["status"]=="PASS" and report["stage"]=="PLAN_ONLY",report
    assert report["historical_plan"]["actions"]=={"BUILD":3,"SKIP":6}
    assert plans==[("initial_plan",report["historical_plan"]["plan_id"])]
    assert not report["production_run"] and snapshot(root)==before
    denied = materialize(root,reports,batch_size=1,execute=True,approve=lambda _: "wrong")
    assert denied["status"]=="FAIL" and not denied["approval"]["accepted"],denied
    assert not denied["production_run"] and snapshot(root)==before


def test_full_campaign_and_explicit_resume(historical):
    root,reports = historical
    before = snapshot(root)
    rows = []
    report = materialize(root,reports,batch_size=1,execute=True,
                         approve=lambda token:token,emit=rows.append)
    assert report["status"]=="PASS" and report["stage"]=="COMPLETE",report
    assert report["production_run"]["outcomes"]=={"PUBLISHED":3,"SKIPPED":6}
    assert report["final_plan"]["actions"]=={"SKIP":9}
    assert len(rows)==9 and len(report["final_canaries"])==6
    totals = report["reconciliation"]["totals"]
    assert totals["partitions"]==9 and totals["bars"]==3 and totals["empty"]==6
    assert totals["target.count"]==6 and totals["eligible.count"]==6
    assert all(snapshot(root)[k]==v for k,v in before.items())
    final = snapshot(root)
    rejected = materialize(root,reports,batch_size=1)
    assert rejected["status"]=="FAIL" and "--resume" in rejected["error"],rejected
    resumed = materialize(root,reports,batch_size=1,execute=True,resume=True,approve=lambda token:token)
    assert resumed["status"]=="PASS",resumed
    assert resumed["production_run"]["outcomes"]=={"SKIPPED":9}
    assert snapshot(root)==final


def test_changed_baseline_and_missing_canary(historical):
    root,reports = historical
    bad = copy.deepcopy(reports)
    bad["regression"]["corpus_revisions_sha256"]="f"*64
    report = materialize(root,bad,batch_size=1,execute=True,
                         approve=lambda _:pytest.fail("Unexpected approval"))
    assert report["status"]=="FAIL" and "revisions changed" in report["error"]
    path = partition_path("ohlcv",CONTRACT,DAY,root,interval="1s")
    path.unlink()
    report = materialize(root,reports,batch_size=1,execute=True,resume=True,
                         approve=lambda _:pytest.fail("Unexpected approval"))
    assert report["status"]=="FAIL" and "canary missing" in report["error"].lower()
    assert not path.exists()
