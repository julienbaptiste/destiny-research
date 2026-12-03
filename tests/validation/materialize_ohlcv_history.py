"""RD.3.D historical OHLCV materialization, with a frozen C.3/C.4/C.5 baseline.

Default: preflight and plan-only. --execute requires the fresh global plan ID.
--resume explicitly permits additional already-valid outputs; never overwrites.
One worker, missing/full, no competing writers. The final plan is read-only.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import DestinyResearch as dr
from config import DATA_ROOT
from DestinyResearch.data.paths import partition_path
from DestinyResearch.data.common.lineage import (
    SourceStat, fingerprint_source, assert_source_unchanged, assert_source_path_unchanged,
)
from DestinyResearch.data.derived.build_trades import _peak_rss_bytes
from qualify_ohlcv import (
    WIDTHS, DAY_NS, EPOCH, BAR_SCHEMA, POPULATIONS, discover, verify_manifest,
    target_catalog, validate_tape_rows, qualify_partition, scan_paths, digest,
    require, metadata, number, _check_footer,
)
from qualify_ohlcv_regression import (
    _baseline, _clock_totals, _key, _unique, _projection, preflight, RSS_LIMIT, REPO,
)

# Byte hashes of the operator-approved private C.6 evidence. No market data
# or raw operator reports are stored in the repository.
BASELINE_HASHES = {
    "canaries": "3be8b9faa9b1d4de8b53cae0ffe23881c1f5c5950b6c2be10b45f2d063f2373a",
    "independent_discovery": "54ea4b11a3acc2f04a74c48da1667087f724a42fe940f4817d8c668122241b92",
    "campaign": "415fa56694d5dd44de06daeb81ed582687d31bb5e2f64de6848dfd5af9e6380d",
    "clock_audit": "fb9a4fd5f8a1787a82a197b9d2dac66753e306297adb3da6a9ba50111223c1e4",
    "regression": "902b559012fd2527a2a024e7088195be5c2d803a6acab0ce284cfa6d55ca78ab",
}
COMPARE_FIELDS = ("bars","statistics","output_sha256","output_bytes",
                  "generator_commit","revisions_sha256")


def load_baselines(directory, *, hashes=BASELINE_HASHES):
    """Check original bytes before parsing, including whitespace and ordering."""
    result = {}
    for name,expected in hashes.items():
        path = Path(directory)/f"rd3c_{name}.json"
        require(path.is_file() and not path.is_symlink(),f"Missing/linked baseline: {path}")
        raw = path.read_bytes()
        require(hashlib.sha256(raw).hexdigest()==expected,f"Frozen baseline SHA mismatch: {path}")
        result[name] = json.loads(raw)
    require(set(result)==set(BASELINE_HASHES),"Incomplete baseline set")
    return result


def _validate_baselines(reports, records, selected, evidence):
    manifest = reports["canaries"]
    discovery = reports["independent_discovery"]
    previous = reports["campaign"]
    clocks = reports["clock_audit"]
    regression = reports["regression"]
    md = digest(manifest)
    require(all(r["status"]=="PASS" for r in reports.values()),"Baseline gate failed")
    require(discovery["mode"]=="discover" and not discovery["generation_runs"]
            and not discovery["qualification"],"Invalid C.2 evidence")
    require(all(r["manifest_sha256"]==md for r in
                (discovery,previous,clocks,regression)),"Baseline manifest mismatch")
    require(regression["campaign_sha256"]==digest(previous)
            and regression["clock_audit_sha256"]==digest(clocks),"Baseline report linkage mismatch")
    corpus = evidence["corpus"]
    require(discovery["independent_discovery"]["corpus"]==regression["corpus"]==corpus,
            "Baseline corpus mismatch")
    keys = {(c,d,i) for c,d in selected for i in WIDTHS}
    baseline = _baseline(manifest,previous,clocks,keys,corpus)
    q = _unique(regression["qualification"])
    require(set(q)==keys and regression["qualified_counts"]=={"PASS":len(keys)}
            and all(q[k]["status"]=="PASS" and
                    all(q[k][f]==baseline[k][f] for f in COMPARE_FIELDS) for k in keys),
            "C.3/C.5 canary evidence mismatch")
    require(regression["execute_skips"] and regression["approval"]["accepted"]
            and regression["actual_skip_count"]==regression["unchanged_outputs"]==len(keys),
            "Executed C.5 no-op gate absent")
    require(regression["preflight"]["status"]=="PASS","C.5 preflight gate absent")
    revisions = digest([t.revision() for t in sorted(records.values(),key=lambda t:t.path)])
    require(revisions==clocks["corpus_revisions_sha256"]==regression["corpus_revisions_sha256"],
            "Frozen C.4/C.5 source revisions changed")
    expected = _clock_totals(clocks,records)
    require(expected==regression["historical_expectations"],"Historical expectations mismatch")
    require(regression["historical_plan"]["actions"]=={
        "BUILD":corpus["expected_partitions"]-len(keys),"SKIP":len(keys)}
        and not regression["historical_plan"]["executed"],"Invalid C.5 historical projection")
    return baseline,expected,revisions


def _expected_paths(root,targets):
    return {partition_path("ohlcv",c,d,root,interval=i):(c,d,i)
            for c,d in targets for i in WIDTHS}


def _inventory(root,paths):
    """Independent canonical output inventory; fail closed on unexpected files."""
    base = root/"derived"/"ohlcv"
    actual = {}
    if not base.exists():
        require(not base.is_symlink(),"Linked OHLCV root")
        return actual
    require(stat.S_ISDIR(base.lstat().st_mode),"Invalid OHLCV root")
    def onerror(exc):
        raise exc
    for folder,dirs,files in os.walk(base,followlinks=False,onerror=onerror):
        for name in dirs:
            require(stat.S_ISDIR((Path(folder)/name).lstat().st_mode),"Linked OHLCV directory")
        for name in files:
            path = Path(folder)/name
            info = path.lstat()
            require(stat.S_ISREG(info.st_mode),f"Nonregular OHLCV file: {path}")
            if path.suffix==".parquet":
                require(path in paths,f"Unexpected OHLCV partition: {path}")
                actual[paths[path]] = SourceStat.from_stat(info)
    return actual


def _hash(root,path):
    with path.open("rb") as handle:
        fp = fingerprint_source(path,handle,data_root=root)
        assert_source_unchanged(path,handle,fp)
    assert_source_path_unchanged(path,fp)
    return fp


def _check_canaries(root,baseline):
    result = {}
    for key,row in sorted(baseline.items()):
        c,d,i = key
        fp = _hash(root,partition_path("ohlcv",c,d,root,interval=i))
        require(fp.sha256==row["output_sha256"] and fp.stat.size_bytes==row["output_bytes"],
                f"Canary physical identity changed: {key}")
        result[key] = fp
    return result


def _plan(root,targets,existing,batch_size):
    started = time.perf_counter()
    plan = dr.plan_ohlcv(all_products=True,intervals=list(WIDTHS),mode="missing",
                         verification="full",data_root=root,batch_size=batch_size)
    projection = _projection(plan,targets,set(existing))
    projection["elapsed_seconds"] = time.perf_counter()-started
    # Compare independently observed output stat identity with the actual
    # approved plan; the executor repeats its own complete preconditions.
    for batch in plan.partitions.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            observed = row["destination_stat"]
            require((SourceStat(**observed) if observed else None)==existing.get(_key(row)),
                    "Plan output snapshot differs from independent inventory")
    return plan,projection


def _memory_gate():
    rss = _peak_rss_bytes()
    require(rss is not None and rss<RSS_LIMIT,"RSS budget exceeded or unavailable")
    return rss


def _approve(plan_id):
    print(f"Type exact plan ID {plan_id} to authorize missing-only historical generation: ",
          end="",file=sys.stderr,flush=True)
    return sys.stdin.readline().strip()


def _execution_report(result,projection,existing,expected_keys):
    """Check exact key/outcome identity, not just aggregate published counts."""
    counts = Counter()
    seen = set()
    for batch in result.partitions.to_batches(max_chunksize=4096):
        for row in batch.to_pylist():
            key = _key(row)
            require(key not in seen,f"Duplicate run key {key}")
            seen.add(key)
            counts[row["outcome"]] += 1
            require((row["planned_action"],row["outcome"])==
                    (("SKIP","SKIPPED") if key in existing else ("BUILD","PUBLISHED")),
                    f"Unexpected execution outcome: {key}")
    require(seen==expected_keys and len(seen)==projection["partitions"] and existing.keys()<=seen,
            "Run scope mismatch")
    require(counts["PUBLISHED"]==projection["actions"].get("BUILD",0)
            and counts["SKIPPED"]==projection["actions"].get("SKIP",0),
            "Run action counts mismatch")
    require(result.summary["published"]==counts["PUBLISHED"]
            and result.summary["skipped"]==counts["SKIPPED"],"Run summary mismatch")
    return dict(counts)


def _reconcile_file(root,path,key,deps,batch_size):
    """Independent physical/footer/counter reconciliation; exact field parity
    for every partition is established separately by the final full plan.
    """
    contract,day,interval = key
    width = WIDTHS[interval]
    lo = (date.fromisoformat(day)-EPOCH).days*DAY_NS
    columns = ["ts_start","ts_end","n_trades","volume","buy_volume","sell_volume",
               "unknown_volume","n_late_trades","late_volume","n_unreliable_ts_recv"]
    with path.open("rb") as handle:
        fp = fingerprint_source(path,handle,data_root=root)
        with pq.ParquetFile(handle,page_checksum_verification=True) as reader:
            m = metadata(reader)
            stats = {p:{f:number(m,p+"."+f) for f in ("count","volume")} for p in POPULATIONS}
            stats["n_unreliable_ts_recv"] = number(m,"n_unreliable_ts_recv")
            require(stats["scanned"]==dict(count=sum(t.row_count for t in deps),
                                          volume=sum(t.volume for t in deps)),
                    f"Scanned tape totals mismatch: {key}")
            require(stats["target"]["count"]==sum(t.dates.get(day,0) for t in deps),
                    f"Target count mismatch: {key}")
            for f in ("count","volume"):
                require(stats["target"][f]==stats["eligible"][f]+stats["excluded"][f],
                        f"Population union mismatch: {key}")
            counts = Counter()
            previous = -1
            bars = 0
            require(reader.schema_arrow.equals(BAR_SCHEMA,check_metadata=False),"Physical schema mismatch")
            for batch in reader.iter_batches(columns=columns,batch_size=batch_size,use_threads=False):
                require(all(c.null_count==0 for c in batch.columns),f"Null bar counter: {key}")
                for row in batch.to_pylist():
                    start = row["ts_start"]
                    require(lo<=start<lo+DAY_NS and start%width==0 and start>previous
                            and row["ts_end"]==start+width,"Bar key/order mismatch")
                    require(row["n_trades"]>0 and row["volume"]>0
                            and row["buy_volume"]+row["sell_volume"]+row["unknown_volume"]==row["volume"]
                            and row["late_volume"]<=row["volume"]
                            and row["n_late_trades"]+row["n_unreliable_ts_recv"]<=row["n_trades"],
                            "Bar population invariant")
                    previous = start
                    bars += 1
                    for name in columns[2:]:
                        counts[name] += row[name]
            require(counts["n_trades"]==stats["eligible"]["count"]
                    and counts["volume"]==stats["eligible"]["volume"]
                    and counts["n_late_trades"]==stats["late"]["count"]
                    and counts["late_volume"]==stats["late"]["volume"]
                    and counts["n_unreliable_ts_recv"]==stats["n_unreliable_ts_recv"],
                    f"Physical rows/footer mismatch: {key}")
            commit,revision = _check_footer(reader,deps,contract,day,interval,stats,bars)
        assert_source_unchanged(path,handle,fp)
    assert_source_path_unchanged(path,fp)
    return dict(contract=contract,utc_date=day,interval=interval,product=deps[0].product,
                bars=bars,statistics=stats,output_bytes=fp.stat.size_bytes,output_sha256=fp.sha256,
                generator_commit=commit,revisions_sha256=revision),fp.stat


def _reconcile(root,paths,targets,expected,clocks,baseline,batch_size,emit):
    started = time.perf_counter()
    snapshots = _inventory(root,paths)
    require(set(snapshots)==set(paths.values()),"Historical output coverage incomplete")
    groups = defaultdict(Counter)
    for n,(path,key) in enumerate(sorted(paths.items()),1):
        row,snapshot = _reconcile_file(root,path,key,targets[key[:2]],batch_size)
        require(snapshot==snapshots[key],f"Output changed during reconciliation: {key}")
        if key in baseline:
            require(all(row[f]==baseline[key][f] for f in COMPARE_FIELDS),"Canary evidence mismatch")
        group = groups[row["product"],key[2]]
        group.update(partitions=1,bars=row["bars"],empty=int(row["bars"]==0),
                     bytes=row["output_bytes"],unreliable=row["statistics"]["n_unreliable_ts_recv"])
        for pop in POPULATIONS:
            for field in ("count","volume"):
                group[pop+"."+field] += row["statistics"][pop][field]
        emit(row)
        if n%250==0 or n==len(paths):
            print(f"[RD.3.D] Reconciled {n}/{len(paths)}",file=sys.stderr,flush=True)
    products = {}
    for product,reference in expected["by_product"].items():
        products[product] = {}
        for interval in WIDTHS:
            g = groups[product,interval]
            ref = reference["intervals"][interval]
            require(g["bars"]==ref["bars"] and g["unreliable"]==reference["unreliable"]["count"],
                    f"C.4 bars/clock mismatch: {product}/{interval}")
            for pop in ("target","eligible","excluded"):
                for f in ("count","volume"):
                    require(g[pop+"."+f]==reference[pop][f],f"C.4 population mismatch: {product}/{interval}")
            for reason in ("undefined_price","zero_size","snapshot"):
                for f in ("count","volume"):
                    require(g["excluded."+reason+"."+f]==
                            clocks["by_product"][product]["population"]["excluded_"+reason][f],
                            "C.4 exclusion reason mismatch")
            late = ref["late"] or {"count":0,"volume":0}
            require(all(g["late."+f]==late[f] for f in ("count","volume")),
                    f"C.4 late mismatch: {product}/{interval}")
            products[product][interval] = dict(g)
    require(_inventory(root,paths)==snapshots,"Output inventory changed during reconciliation")
    total = sum(groups.values(),Counter())
    require(total["bars"]==expected["bars"] and total["partitions"]==len(paths),
            "Historical global totals mismatch")
    # Every active target has exactly one daily bar; all three intervals
    # are sparse, so each inactive UTC target has three empty partitions.
    require(total["empty"]==len(paths)-len(WIDTHS)*expected["bars_by_interval"]["1d"],
            "Historical empty partition count mismatch")
    return dict(by_product=products,totals=dict(total),
                elapsed_seconds=time.perf_counter()-started),snapshots


def materialize(root,reports,*,batch_size=100_000,execute=False,resume=False,
                approve=_approve,checkpoint=lambda report:None,emit=lambda row:None,
                save_plan=lambda name,plan:None):
    started = time.perf_counter()
    report = dict(status="FAIL",stage="BASELINES",execute=execute,resume=resume,
                  approval=None,production_run=None,started_at_utc=datetime.now(timezone.utc).isoformat())
    try:
        require(1<=batch_size<=1_000_000,"Invalid batch size")
        root = Path(root).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="destiny-ohlcv-history-") as scratch:
            with duckdb.connect(config={"threads":1,"memory_limit":"512MB",
                                        "temp_directory":scratch}) as con:
                print("[RD.3.D] Independent source discovery",file=sys.stderr,flush=True)
                t0 = time.perf_counter()
                records,source_snapshot = discover(root,con)
                selected,evidence = verify_manifest(reports["canaries"],root,records)
                baseline,expected,revisions = _validate_baselines(reports,records,selected,evidence)
                targets = target_catalog(records)
                paths = _expected_paths(root,targets)
                existing = _inventory(root,paths)
                require(set(baseline)<=set(existing),"Original canary missing")
                require(resume or set(existing)==set(baseline),
                        "Additional outputs exist; inspect previous audit and use --resume")
                canaries = _check_canaries(root,baseline)
                report.update(corpus=evidence["corpus"],historical_expectations=expected,
                              corpus_revisions_sha256=revisions,existing_partitions=len(existing),
                              discovery_seconds=time.perf_counter()-t0,stage="PLANNING")
                print("[RD.3.D] Fresh global missing/full plan",file=sys.stderr,flush=True)
                plan,projection = _plan(root,targets,existing,batch_size)
                report["historical_plan"] = projection
                save_plan("initial_plan",plan)
                require(scan_paths(root)==source_snapshot and _inventory(root,paths)==existing
                        and _check_canaries(root,baseline)==canaries,"Preapproval snapshot changed")
                _memory_gate()
                if not execute:
                    report.update(status="PASS",stage="PLAN_ONLY")
                else:
                    report["approval"] = dict(plan_id=plan.plan_id,accepted=False)
                    report["stage"]="APPROVAL"
                    checkpoint(report)
                    print(json.dumps(projection,indent=2),file=sys.stderr,flush=True)
                    require(approve(plan.plan_id)==plan.plan_id,"Historical plan confirmation refused")
                    report["approval"]["accepted"]=True
                    report["stage"]="EXECUTION"
                    checkpoint(report)
                    require(scan_paths(root)==source_snapshot and _inventory(root,paths)==existing
                            and _check_canaries(root,baseline)==canaries,"Approved snapshots changed")
                    t0 = time.perf_counter()
                    result = dr.execute_ohlcv_plan(plan,confirm_plan_id=plan.plan_id,
                                                  progress=True,on_error="stop")
                    report["production_run"] = dict(status=result.status,run_id=result.run_id,
                        report_dir=str(result.report_dir),summary=result.summary,
                        elapsed_seconds=time.perf_counter()-t0)
                    projection["executed"]=True
                    checkpoint(report)
                    require(result.plan_id==projection["plan_id"] and result.status=="COMPLETED" and not result.audit_errors,
                            "Historical execution incomplete; inspect production audit, then replan")
                    report["production_run"]["outcomes"] = _execution_report(result,projection,existing,set(paths.values()))
                    del result,plan
                    require(scan_paths(root)==source_snapshot and _check_canaries(root,baseline)==canaries,
                            "Source or original canary changed after execution")
                    after_execution = _inventory(root,paths)
                    require(all(after_execution.get(k)==s for k,s in existing.items()),
                            "Preexisting output changed")
                    report["stage"]="RECONCILIATION"
                    checkpoint(report)
                    report["reconciliation"],output_snapshot = _reconcile(
                        root,paths,targets,expected,reports["clock_audit"],baseline,batch_size,emit)
                    report["stage"]="FINAL_FULL_VERIFICATION"
                    checkpoint(report)
                    final,verification = _plan(root,targets,output_snapshot,batch_size)
                    require(verification["actions"]=={"SKIP":len(paths)},"Final plan not all SKIP")
                    report["final_plan"] = verification
                    save_plan("final_plan",final)
                    del final
                    # DuckDB exact oracle remains independent on original canaries.
                    for t in {t.path:t for deps in selected.values() for t in deps}.values():
                        validate_tape_rows(root,t,batch_size)
                    qualified = []
                    for key in sorted(baseline):
                        c,d,i = key
                        row = qualify_partition(root,con,c,d,i,selected[c,d],batch_size=batch_size)
                        require(row["status"]=="PASS" and
                                all(row[f]==baseline[key][f] for f in COMPARE_FIELDS),
                                f"Final independent canary failed: {key}")
                        qualified.append(row)
                    report["final_canaries"] = qualified
                    require(scan_paths(root)==source_snapshot and _inventory(root,paths)==output_snapshot
                            and _check_canaries(root,baseline)==canaries,"Final snapshot mismatch")
                    _memory_gate()
                    report.update(status="PASS",stage="COMPLETE")
    except KeyboardInterrupt:
        report.update(status="INTERRUPTED",error="Operator interruption; inspect persisted audits and replan")
    except Exception as exc:
        report["error"]=f"{type(exc).__name__}: {exc}"
    report.update(elapsed_seconds=time.perf_counter()-started,peak_rss_bytes=_peak_rss_bytes(),
                  ended_at_utc=datetime.now(timezone.utc).isoformat())
    return report


def _write_report(path,report):
    """Publish a complete checkpoint atomically in the unique audit directory."""
    tmp = path.with_suffix(".tmp")
    with tmp.open("w",encoding="utf-8") as handle:
        json.dump(report,handle,indent=2,sort_keys=True,allow_nan=False)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp,path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root",type=Path,default=DATA_ROOT)
    parser.add_argument("--baseline-dir",type=Path)
    parser.add_argument("--batch-size",type=int,default=100_000)
    parser.add_argument("--execute",action="store_true")
    parser.add_argument("--resume",action="store_true")
    args = parser.parse_args()
    root = args.data_root.resolve(strict=True)
    baseline_dir = args.baseline_dir or root/"audits"/"qualification_baseline"/"rd3c_ohlcv"
    commit = subprocess.check_output(["git","rev-parse","HEAD"],cwd=REPO,text=True).strip()
    if subprocess.check_output(["git","status","--porcelain"],cwd=REPO,text=True).strip():
        parser.error("Use a clean checkout")
    directory = root/"audits"/"qualification"/"rd3d"/uuid4().hex
    require(directory.resolve()==directory,"Audit directory redirects outside canonical location")
    directory.mkdir(parents=True,exist_ok=False)
    path = directory/"report.json"
    provenance = dict(git_commit=commit,git_dirty=False,duckdb_version=duckdb.__version__,
                      pyarrow_version=pa.__version__,baseline_sha256=BASELINE_HASHES,
                      audit_dir=str(directory))
    try:
        reports = load_baselines(baseline_dir)
    except Exception as exc:
        report = dict(status="FAIL",stage="BASELINES",error=f"{type(exc).__name__}: {exc}",**provenance)
        _write_report(path,report)
        print(json.dumps(report,indent=2,sort_keys=True))
        return 2
    tests = preflight()
    def checkpoint(report):
        _write_report(path,dict(**report,**provenance,preflight=tests))
    def save_plan(name,plan):
        # Persist the actual plan rows before approval, not a reusable token.
        target = directory/(name+".parquet")
        pq.write_table(plan.partitions,target.with_suffix(".tmp"),compression="zstd",write_page_checksum=True)
        os.replace(target.with_suffix(".tmp"),target)
    with (directory/"reconciled_partitions.jsonl").open("x",encoding="utf-8") as stream:
        def emit(row):
            stream.write(json.dumps(row,sort_keys=True,allow_nan=False)+"\n")
            stream.flush()
        report = materialize(root,reports,batch_size=args.batch_size,execute=args.execute,
                             resume=args.resume,checkpoint=checkpoint,emit=emit,save_plan=save_plan) if tests["status"]=="PASS" else dict(
                             status="FAIL",stage="PREFLIGHT",error="Candidate preflight failed")
    checkpoint(report)
    print(json.dumps(dict(**report,**provenance,preflight=tests),indent=2,sort_keys=True,allow_nan=False))
    print(f"[RD.3.D] {report['status']} {report['stage']}: {path}",file=sys.stderr,flush=True)
    return 0 if report["status"]=="PASS" else 2


if __name__=="__main__":
    raise SystemExit(main())
