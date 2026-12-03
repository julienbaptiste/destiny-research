"""RD.3.C.5: full plan projection, real canary no-op execution and requalification.

The global plan is NEVER executed. Only exact canary plans containing exclusively
SKIP/UP_TO_DATE may be executed, after one explicit operator confirmation.
Such runs write production audit/index artifacts, never OHLCV bars. No force,
overwrite, repair or historical materialization. Stop all upstream writers.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))

import duckdb
import pyarrow as pa
import DestinyResearch as dr
from config import DATA_ROOT
from DestinyResearch.data.paths import partition_path
from DestinyResearch.data.common.lineage import (
    fingerprint_source, assert_source_unchanged, assert_source_path_unchanged,
)
from DestinyResearch.data.derived.build_trades import _peak_rss_bytes
from qualify_ohlcv import (
    WIDTHS, BAR_SCHEMA, discover, verify_manifest, target_catalog, validate_tape_rows,
    qualify_partition, scan_paths, digest, require,
)
from run_ohlcv_campaign import check_plan

RSS_LIMIT = 2*1024**3
REPO = Path(__file__).resolve().parents[2]


def _key(row):
    return row["contract"],row["utc_date"],row["interval"]


def _unique(rows):
    result = {}
    for row in rows:
        key = _key(row)
        require(key not in result, f"Duplicate partition: {key}")
        result[key] = row
    return result


def _fingerprints(root, keys):
    """Check exact physical output scope and capture hashes plus stat snapshots."""
    base = root/"derived"/"ohlcv"
    require(base.is_dir() and not base.is_symlink(),"Missing or linked OHLCV root")
    expected = {partition_path("ohlcv",c,d,root,interval=i): (c,d,i) for c,d,i in keys}
    actual = set()
    for path in base.rglob("*"):
        require(not path.is_symlink(),f"Unexpected OHLCV symlink: {path}")
        if path.suffix==".parquet":
            require(path.is_file(),f"Invalid OHLCV file: {path}")
            actual.add(path)
    require(actual==set(expected),"Materialized OHLCV scope differs from C.3 canaries")
    result = {}
    for path,key in sorted(expected.items()):
        with path.open("rb") as handle:
            fp = fingerprint_source(path,handle,data_root=root)
            assert_source_unchanged(path,handle,fp)
        assert_source_path_unchanged(path,fp)
        result[key] = fp
    return result


def _baseline(manifest, previous, clocks, keys, corpus):
    expected_digest = digest(manifest)
    require(previous["status"]=="PASS" and previous["mode"]=="generate"
            and clocks["status"]=="PASS","Require successful C.3 and C.4 reports")
    require(previous["manifest_sha256"]==clocks["manifest_sha256"]==expected_digest,
            "Campaign/audit manifest identity mismatch")
    require(previous["independent_discovery"]["corpus"]==clocks["corpus"]==corpus,
            "Historical corpus totals differ")
    baseline = _unique(previous["qualification"])
    require(set(baseline)==keys and all(r["status"]=="PASS" for r in baseline.values())
            and previous["qualified_counts"]=={"PASS":len(keys)},"C.3 qualification scope mismatch")
    require(previous["approval"]["accepted"],"C.3 generation was not approved")
    return baseline


def _projection(plan, targets, keys):
    """Reconcile every historical plan key and source manifest, never execute it."""
    require(plan.discovery_complete and plan.executable and not plan.issues.num_rows,
            "Historical plan has unresolved discovery/issues")
    require(plan.mode=="missing" and plan.verification=="full","Wrong projection policy")
    expected = {(c,d,i) for c,d in targets for i in WIDTHS}
    require(keys <= expected,"Unknown canary target")
    seen = set()
    counts = Counter()
    by_product = defaultdict(Counter)
    for batch in plan.partitions.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            key = _key(row)
            require(key in expected and key not in seen,f"Unexpected or duplicate plan key: {key}")
            seen.add(key)
            deps = targets[key[:2]]
            require(json.loads(row["dependency_manifest_json"])==[t.revision() for t in deps],
                    f"Historical plan dependency mismatch: {key}")
            action = ("SKIP","UP_TO_DATE") if key in keys else ("BUILD","MISSING")
            require((row["action"],row["freshness"])==action,
                    f"Unexpected historical decision for {key}: {row['action']}/{row['freshness']}")
            counts[row["action"]] += 1
            by_product[row["product"]][row["action"]] += 1
    require(seen==expected,"Incomplete historical plan")
    return dict(plan_id=plan.plan_id, actions=dict(counts),
                by_product={k:dict(v) for k,v in sorted(by_product.items())},
                partitions=len(seen),executed=False)


def _clock_totals(clocks, records):
    """Validate C.4 integer expectations and expose them for the RD.3.D gate."""
    by_product = clocks["by_product"]
    require(set(by_product)=={t.product for t in records.values()},"C.4 product scope mismatch")
    expected = {}
    for product, row in sorted(by_product.items()):
        tapes = [t for t in records.values() if t.product==product]
        pop = row["population"]
        for metric, target in (("count",sum(t.row_count for t in tapes)),
                               ("volume",sum(t.volume for t in tapes))):
            require(pop["target"][metric]==target and
                    pop["eligible"][metric]+pop["excluded"][metric]==target and
                    pop["reliable"][metric]+pop["unreliable"][metric]==pop["eligible"][metric],
                    f"C.4 population mismatch: {product}/{metric}")
        require(row["tapes"]==len(tapes),"C.4 tape count mismatch")
        expected[product] = dict(tapes=len(tapes),target=pop["target"],
                                 eligible=pop["eligible"],excluded=pop["excluded"],
                                 unreliable=pop["unreliable"],
                                 intervals={name:dict(bars=row["intervals"][name]["bars"],
                                    late=(None if row["intervals"][name]["cutoffs"] is None
                                          else {k:row["intervals"][name]["cutoffs"]["0"][k]
                                                for k in ("count","volume")}))
                                    for name in WIDTHS})
    totals = {name:sum(v["intervals"][name]["bars"] for v in expected.values()) for name in WIDTHS}
    return dict(by_product=expected,bars_by_interval=totals,bars=sum(totals.values()))


def _read_public(root,key,baseline,batch_size):
    """Exercise the streaming public API, with bounded row-count/volume checks."""
    started = time.perf_counter()
    c,d,i = key
    rows = volume = prints = 0
    previous = -1
    with dr.scan("ohlcv",c,date=d,interval=i,data_root=root,batch_size=batch_size) as reader:
        for batch in reader:
            require(batch.schema.equals(BAR_SCHEMA,check_metadata=False),"Public scan schema mismatch")
            for row in batch.to_pylist():
                require(row["ts_start"]>previous,"Public scan bar order mismatch")
                previous = row["ts_start"]
                rows += 1
                volume += row["volume"]
                prints += row["n_trades"]
    require(rows==baseline["bars"] and
            volume==baseline["statistics"]["eligible"]["volume"] and
            prints==baseline["statistics"]["eligible"]["count"],"Public scan totals mismatch")
    return dict(contract=c,utc_date=d,interval=i,bars=rows,volume=volume,prints=prints,
                elapsed_seconds=time.perf_counter()-started)


def _approve(token):
    print(f"Type {token} to execute only approved SKIP plans (audit/index writes only): ",
          end="",file=sys.stderr,flush=True)
    return sys.stdin.readline().strip()


def qualify(root,manifest,previous,clocks,*,batch_size=100_000,execute_skips=False,approve=_approve):
    started = time.perf_counter()
    report = dict(status="FAIL",manifest_sha256=digest(manifest),
                  campaign_sha256=digest(previous),clock_audit_sha256=digest(clocks),
                  execute_skips=execute_skips,approval=None,skip_runs=[],qualification=[],
                  public_reads=[],started_at_utc=datetime.now(timezone.utc).isoformat())
    try:
        require(1<=batch_size<=1_000_000,"Invalid batch size")
        root = Path(root).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="destiny-ohlcv-regression-") as scratch:
            with duckdb.connect(config={"threads":1,"memory_limit":"512MB",
                                        "temp_directory":scratch}) as con:
                print("[C.5] Independent discovery and frozen C.4 revisions",file=sys.stderr,flush=True)
                t0 = time.perf_counter()
                records,snapshot = discover(root,con)
                selected,evidence = verify_manifest(manifest,root,records)
                revisions = digest([t.revision() for t in sorted(records.values(),key=lambda t:t.path)])
                require(revisions==clocks["corpus_revisions_sha256"],"Corpus revisions changed since C.4")
                report.update(corpus=evidence["corpus"],corpus_revisions_sha256=revisions,
                              discovery_seconds=time.perf_counter()-t0)
                keys = {(c,d,i) for c,d in selected for i in WIDTHS}
                baseline = _baseline(manifest,previous,clocks,keys,evidence["corpus"])
                before = _fingerprints(root,keys)
                require(all(fp.sha256==baseline[k]["output_sha256"] and
                            fp.stat.size_bytes==baseline[k]["output_bytes"] for k,fp in before.items()),
                        "Physical output differs from C.3")
                report["historical_expectations"] = _clock_totals(clocks,records)
                print("[C.5] Global missing/full plan (read-only)",file=sys.stderr,flush=True)
                t0 = time.perf_counter()
                plan = dr.plan_ohlcv(all_products=True,intervals=list(WIDTHS),
                                     mode="missing",verification="full",data_root=root,batch_size=batch_size)
                report["historical_plan"] = _projection(plan,target_catalog(records),keys)
                report["historical_plan"]["elapsed_seconds"] = time.perf_counter()-t0
                del plan
                require(scan_paths(root)==snapshot and _fingerprints(root,keys)==before,
                        "Planning changed source/output snapshots")
                # Verify every physical bar independently before authorizing any
                # no-op execution. The C.3 report binds all exact statistics.
                used = {t.path:t for deps in selected.values() for t in deps}
                for t in used.values():
                    validate_tape_rows(root,t,batch_size)
                for key in sorted(keys):
                    c,d,i = key
                    row = qualify_partition(root,con,c,d,i,selected[c,d],batch_size=batch_size)
                    report["qualification"].append(row)
                    require(row["status"]=="PASS",f"Independent qualification failed: {key}: {row.get('error')}")
                    require(all(row[f]==baseline[key][f] for f in (
                        "bars","statistics","output_sha256","output_bytes","generator_commit",
                        "revisions_sha256")),f"C.3 evidence differs: {key}")
                    report["public_reads"].append(_read_public(root,key,row,batch_size))
                require(scan_paths(root)==snapshot and _fingerprints(root,keys)==before,
                        "Verification changed source/output snapshots")
                if execute_skips:
                    policy = dict(data_root=str(root),mode="missing/full, SKIP only",
                                  manifest_sha256=report["manifest_sha256"],
                                  corpus_revisions_sha256=revisions,
                                  outputs=[dict(key=list(k),sha256=before[k].sha256) for k in sorted(keys)])
                    token = digest(policy)
                    report["approval"] = dict(campaign_id=token,policy=policy,accepted=False)
                    print(f"[C.5] {len(keys)} existing partitions; no BUILD/REBUILD permitted.",
                          file=sys.stderr,flush=True)
                    require(approve(token)==token,"No-op campaign confirmation refused")
                    report["approval"]["accepted"] = True
                    dates = defaultdict(list)
                    for c,d in selected:
                        dates[d].append(c)
                    for day,contracts in sorted(dates.items()):
                        print(f"[C.5] No-op group {day}: {', '.join(sorted(contracts))}",
                              file=sys.stderr,flush=True)
                        require(scan_paths(root)==snapshot and _fingerprints(root,keys)==before,
                                "Source/output changed before no-op planning")
                        t0 = time.perf_counter()
                        plan = dr.plan_ohlcv(contracts=sorted(contracts),date=day,intervals=list(WIDTHS),
                                             mode="missing",verification="full",data_root=root,batch_size=batch_size)
                        rows = check_plan(plan,day,selected)
                        require(all(r["action"]=="SKIP" and r["freshness"]=="UP_TO_DATE" for r in rows),
                                "No-op plan contains a forbidden action")
                        run = dict(utc_date=day,plan_id=plan.plan_id,
                                   planning_seconds=time.perf_counter()-t0,status="EXECUTING")
                        report["skip_runs"].append(run)
                        t0 = time.perf_counter()
                        result = dr.execute_ohlcv_plan(plan,confirm_plan_id=plan.plan_id,
                                                      progress=False,on_error="stop")
                        run.update(status=result.status,run_id=result.run_id,report_dir=str(result.report_dir),
                                   elapsed_seconds=time.perf_counter()-t0,summary=result.summary,
                                   partitions=result.partitions.to_pylist())
                        require(result.status=="COMPLETED" and not result.audit_errors and
                                result.summary["published"]==0 and result.summary["skipped"]==len(rows) and
                                all(r["outcome"]=="SKIPPED" for r in run["partitions"]),
                                "No-op execution did not skip every approved partition")
                        require(_fingerprints(root,keys)==before,"No-op execution modified OHLCV outputs")
                require(scan_paths(root)==snapshot and _fingerprints(root,keys)==before,
                        "Final source/output snapshot mismatch")
                report.update(unchanged_outputs=len(keys),
                              qualified_counts=dict(Counter(r["status"] for r in report["qualification"])),
                              actual_skip_count=sum(r["summary"]["skipped"] for r in report["skip_runs"]),
                              public_read_seconds=sum(r["elapsed_seconds"] for r in report["public_reads"]),
                              independent_qualification_seconds=sum(r["elapsed_seconds"] for r in report["qualification"]))
                require(not execute_skips or report["actual_skip_count"]==len(keys),
                        "Incomplete executed no-op coverage")
                rss = _peak_rss_bytes()
                require(rss is not None and rss<RSS_LIMIT,"Qualification RSS budget exceeded/unavailable")
                report["status"] = "PASS"
    except KeyboardInterrupt:
        report.update(status="INTERRUPTED",error="Operator interruption; inspect no-op audits")
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
    report.update(elapsed_seconds=time.perf_counter()-started,peak_rss_bytes=_peak_rss_bytes(),
                  ended_at_utc=datetime.now(timezone.utc).isoformat())
    return report


def preflight():
    """Stream test output to stderr and keep exact suite summary lines in JSON."""
    started = time.perf_counter()
    summaries = []
    with subprocess.Popen([sys.executable,"-u","tests/safety_net/run_candidate_preflight.py"],
                          cwd=REPO,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
                          text=True,bufsize=1) as proc:
        for line in proc.stdout:
            print(line,end="",file=sys.stderr,flush=True)
            if re.search(r"\b\d+ passed\b|\b\d+ failed\b|^\[(PASS|FAIL)\]|candidate preflight (PASSED|FAILED)",line):
                # Strip ANSI terminal escapes; preserve exact pytest totals.
                summaries.append(re.sub(r"\x1b\[[0-9;]*m","",line).strip())
        code = proc.wait()
    return dict(status="PASS" if code==0 else "FAIL",exit_code=code,
                elapsed_seconds=time.perf_counter()-started,summaries=summaries)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest",type=Path,required=True)
    parser.add_argument("--campaign",type=Path,required=True)
    parser.add_argument("--clocks",type=Path,required=True)
    parser.add_argument("--data-root",type=Path,default=DATA_ROOT)
    parser.add_argument("--batch-size",type=int,default=100_000)
    parser.add_argument("--execute-skips",action="store_true")
    args = parser.parse_args()
    manifest,previous,clocks = (json.loads(p.read_text()) for p in (args.manifest,args.campaign,args.clocks))
    commit = subprocess.check_output(["git","rev-parse","HEAD"],cwd=REPO,text=True).strip()
    dirty = bool(subprocess.check_output(["git","status","--porcelain"],cwd=REPO,text=True).strip())
    if dirty:
        parser.error("Use a clean checkout for C.5 evidence")
    tests = preflight()
    report = qualify(args.data_root,manifest,previous,clocks,batch_size=args.batch_size,
                     execute_skips=args.execute_skips) if tests["status"]=="PASS" else dict(
                         status="FAIL",error="Candidate preflight failed")
    report.update(preflight=tests,git_commit=commit,git_dirty=dirty,duckdb_version=duckdb.__version__,
                  pyarrow_version=pa.__version__)
    print(json.dumps(report,indent=2,sort_keys=True,allow_nan=False))
    print(f"[C.5] {report['status']}",file=sys.stderr,flush=True)
    return 0 if report["status"]=="PASS" else 2


if __name__=="__main__":
    raise SystemExit(main())
