"""RD.3.C campaign runner: independent discovery, scoped generation and checks.

Default is discovery-only. The explicit --generate flag requests a single
interactive approval of an exact manifest and missing-only publication policy.
Each UTC-date group is freshly planned and checked before delegated execution;
no force/rebuild or scope expansion. Full audit and per-key qualification
evidence are returned together on stdout. Progress and prompts use stderr.
"""
from __future__ import annotations

import argparse
from collections import defaultdict, Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0,str(Path(__file__).resolve().parents[2]))

import duckdb
import pyarrow as pa
import DestinyResearch as dr
from config import DATA_ROOT
from DestinyResearch.data.derived.build_trades import _peak_rss_bytes
from qualify_ohlcv import (
    WIDTHS, discover, verify_manifest, validate_tape_rows, qualify_partition,
    scan_paths, digest, require,
)


def check_plan(plan, day, selected):
    """Match the exact approved key set, revisions and no-overwrite policy."""
    rows = plan.partitions.to_pylist()
    expected = {(c,d,i) for c,d in selected if d == day for i in WIDTHS}
    keys = [(r["contract"],r["utc_date"],r["interval"]) for r in rows]
    require(plan.executable and plan.discovery_complete and not plan.issues.num_rows,
            "Unresolved generation plan")
    require(len(keys) == len(expected) and set(keys) == expected,
            "Generation plan differs from approved exact keys")
    for row in rows:
        key = row["contract"],row["utc_date"]
        deps = selected[key]
        revisions = json.loads(row["dependency_manifest_json"])
        require(revisions == [t.revision() for t in deps],
                f"Plan source revisions changed: {key}")
        require((row["action"],row["freshness"]) in
                {("BUILD","MISSING"),("SKIP","UP_TO_DATE")},
                f"Disallowed action {row['action']} / {row['freshness']} for {key}")
    return rows


def _approval(token):
    print(f"Type campaign ID {token} to authorize missing-only generation: ",
          end="",file=sys.stderr,flush=True)
    return sys.stdin.readline().strip()


def campaign(root, manifest, *, mode="discover", batch_size=100_000, approve=_approval):
    started = time.perf_counter()
    report = dict(status="FAIL", mode=mode, manifest_sha256=digest(manifest),
                  started_at_utc=datetime.now(timezone.utc).isoformat(),
                  generation_runs=[], qualification=[], independent_discovery=None,
                  approval=None)
    try:
        require(mode in ("discover","verify","generate"), "Invalid campaign mode")
        require(1 <= batch_size <= 1_000_000, "Invalid batch size")
        root = Path(root).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="destiny-ohlcv-qualification-") as scratch:
            with duckdb.connect(config={"memory_limit":"512MB","threads":1,
                                        "temp_directory":scratch}) as con:
                print("[campaign] Independent full-corpus discovery",file=sys.stderr,flush=True)
                t0 = time.perf_counter()
                records, snapshot = discover(root,con)
                selected, independent = verify_manifest(manifest,root,records)
                used = {t.path:t for deps in selected.values() for t in deps}
                for t in used.values():
                    validate_tape_rows(root,t,batch_size)
                require(scan_paths(root)==snapshot,"Tape inventory changed after selected validation")
                report["independent_discovery"] = dict(
                    **independent, selected_utc_keys=len(selected),
                    selected_partitions=len(selected)*len(WIDTHS),
                    selected_unique_tapes=len(used),
                    selected_unique_rows=sum(t.row_count for t in used.values()),
                    elapsed_seconds=time.perf_counter()-t0, status="PASS")
                if mode == "discover":
                    report["status"] = "PASS"
                else:
                    if mode == "generate":
                        # Approval binds all selected source revisions and the
                        # complete exact key set, not just a contract/date range.
                        policy = dict(data_root=str(root), manifest_sha256=report["manifest_sha256"],
                                      mode="missing/full", intervals=list(WIDTHS),
                                      keys=[list(k) for k in sorted(selected)],
                                      revisions=[t.revision() for t in sorted(used.values(),key=lambda x:x.path)])
                        token = digest(policy)
                        report["approval"] = dict(campaign_id=token, policy=policy, accepted=False)
                        for contract,day in sorted(selected):
                            print(f"  {contract} {day}: 1s, 1m, 1d",file=sys.stderr)
                        print("Missing outputs may be created; existing outputs must independently "
                              "reconcile in the full plan or the campaign stops. No overwrite.",
                              file=sys.stderr,flush=True)
                        require(approve(token)==token,"Campaign confirmation refused")
                        report["approval"]["accepted"]=True
                        by_date = defaultdict(list)
                        for contract,day in selected:
                            by_date[day].append(contract)
                        for day, contracts in sorted(by_date.items()):
                            print(f"[campaign] Generation group {day}: {', '.join(sorted(contracts))}",
                                  file=sys.stderr,flush=True)
                            require(scan_paths(root)==snapshot,"Tape inventory changed since approval")
                            t0 = time.perf_counter()
                            plan = dr.plan_ohlcv(contracts=sorted(contracts),date=day,
                                                 intervals=list(WIDTHS),mode="missing",
                                                 verification="full",batch_size=batch_size,data_root=root)
                            rows = check_plan(plan,day,selected)
                            run = dict(utc_date=day, contracts=sorted(contracts),plan_id=plan.plan_id,
                                       planning_seconds=time.perf_counter()-t0,
                                       actions=dict(Counter(r["action"] for r in rows)),
                                       status="EXECUTING")
                            report["generation_runs"].append(run)
                            # The exact per-group plan is checked against the
                            # explicitly approved campaign before forwarding its ID.
                            result = dr.execute_ohlcv_plan(plan,confirm_plan_id=plan.plan_id,
                                                          progress=False,on_error="stop")
                            run.update(status=result.status,run_id=result.run_id,
                                       report_dir=str(result.report_dir), summary=result.summary,
                                       partitions=result.partitions.to_pylist())
                            require(result.status=="COMPLETED" and not result.audit_errors,
                                    "Generation did not complete cleanly; replan before resuming")
                            require(result.summary["published"]==run["actions"].get("BUILD",0)
                                    and result.summary["skipped"]==run["actions"].get("SKIP",0),
                                    "Generation outcome differs from approved plan")
                    for (contract,day),deps in sorted(selected.items()):
                        for interval in WIDTHS:
                            print(f"[campaign] Qualify {contract} {day} {interval}",
                                  file=sys.stderr,flush=True)
                            item = qualify_partition(root,con,contract,day,interval,deps,
                                                     batch_size=batch_size)
                            report["qualification"].append(item)
                    require(scan_paths(root)==snapshot,"Tape inventory changed during campaign")
                    require(all(row["status"]=="PASS" for row in report["qualification"]),
                            "At least one independent partition qualification failed")
                    report["status"]="PASS"
    except KeyboardInterrupt:
        report.update(status="INTERRUPTED",error="Operator interruption; inspect generation audits and replan")
    except Exception as exc:
        report["error"]=f"{type(exc).__name__}: {exc}"
    report["qualified_counts"]=dict(Counter(r["status"] for r in report["qualification"]))
    report["elapsed_seconds"]=time.perf_counter()-started
    report["peak_rss_bytes"]=_peak_rss_bytes()
    report["ended_at_utc"]=datetime.now(timezone.utc).isoformat()
    return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest",type=Path,required=True)
    parser.add_argument("--data-root",type=Path,default=DATA_ROOT)
    parser.add_argument("--batch-size",type=int,default=100_000)
    group=parser.add_mutually_exclusive_group()
    group.add_argument("--verify-only",action="store_true")
    group.add_argument("--generate",action="store_true")
    args=parser.parse_args()
    manifest=json.loads(args.manifest.read_text())
    repo=Path(__file__).resolve().parents[2]
    commit=subprocess.check_output(["git","rev-parse","HEAD"],cwd=repo,text=True).strip()
    dirty=bool(subprocess.check_output(["git","status","--porcelain"],cwd=repo,text=True).strip())
    if args.generate and dirty:
        parser.error("Generation requires clean Git checkout")
    mode="generate" if args.generate else "verify" if args.verify_only else "discover"
    report=campaign(args.data_root,manifest,mode=mode,batch_size=args.batch_size)
    report.update(git_commit=commit,git_dirty=dirty,duckdb_version=duckdb.__version__,
                  pyarrow_version=pa.__version__)
    print(json.dumps(report,indent=2,sort_keys=True,allow_nan=False))
    print(f"[campaign] {report['status']}",file=sys.stderr)
    return 0 if report["status"]=="PASS" else 2


if __name__=="__main__":
    raise SystemExit(main())
