"""RD.3.C.4: empirical clock and bar-cutoff audit of the observed Trades corpus.

Read-only market data. Exact population and volume counters; discrete empirical
quantiles of signed integer nanoseconds. HKEX SendTime is descriptive only.
The temporary DuckDB database/spill directory is outside DATA_ROOT. No bars,
indexes, or source files are created or modified.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import duckdb
import pyarrow as pa

from config import DATA_ROOT
from DestinyResearch.data.derived.build_trades import _peak_rss_bytes
from qualify_ohlcv import WIDTHS, discover, verify_manifest, scan_paths, digest, require

# V1 normative literals, independent from the production aggregation code.
GRACE_NS = (0, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000)
PERCENTILES = ("p50", "p90", "p99", "p999")
ELIGIBLE = "price <> 9223372036854775807 AND size > 0 AND (flags & 32) = 0"
CAPTURE = "ts_recv <> 0 AND ts_recv >= ts_event AND (flags & 8) = 0"
DESCRIPTIVE = "ts_recv <> 0 AND ts_event <> 0"
REASONS = {
    "zero_event": "ts_event = 0",
    "zero_recv": "ts_recv = 0",
    "recv_before_event": "ts_recv < ts_event",
    "equal_clocks": "ts_recv = ts_event",
    "bad_recv_flag": "(flags & 8) <> 0",
    "coarse_event_flag": "(norm_flags & 4) <> 0",
}
POPULATIONS = {
    "target": "TRUE",
    "eligible": ELIGIBLE,
    "excluded": f"NOT ({ELIGIBLE})",
    "excluded_undefined_price": "price = 9223372036854775807",
    "excluded_zero_size": "size = 0",
    "excluded_snapshot": "(flags & 32) <> 0",
}


def pair(count=0, volume=0):
    return {"count": int(count), "volume": int(volume)}


def _pair_sql(condition):
    return (f"count(*) FILTER (WHERE {condition}), "
            f"coalesce(sum(size::HUGEINT) FILTER (WHERE {condition}), 0)")


def _paths(root, tapes):
    return [str(root/t.path) for t in tapes]


def _population(con, provider):
    """Exact counts for all prints and overlapping anomaly reasons."""
    predicates = dict(POPULATIONS)
    predicates.update({"all_"+name: condition for name, condition in REASONS.items()})
    predicates.update({"eligible_"+name: f"({ELIGIBLE}) AND ({condition})"
                       for name, condition in REASONS.items()})
    reliable = CAPTURE if provider == "databento" else "FALSE"
    predicates["reliable"] = f"({ELIGIBLE}) AND ({reliable})"
    predicates["unreliable"] = f"({ELIGIBLE}) AND NOT ({reliable})"
    predicates["descriptive_nonzero"] = f"({ELIGIBLE}) AND ({DESCRIPTIVE})"
    row = con.execute("SELECT "+", ".join(_pair_sql(p) for p in predicates.values())+
                      " FROM clock_prints").fetchone()
    result = {k: pair(*row[2*i:2*i+2]) for i,k in enumerate(predicates)}
    for metric in ("count", "volume"):
        require(result["target"][metric] ==
                result["eligible"][metric]+result["excluded"][metric],
                "Exclusion union reconciliation")
        require(result["eligible"][metric] ==
                result["reliable"][metric]+result["unreliable"][metric],
                "Clock reliability reconciliation")
    return result


def _cutoffs(con, width, provider):
    """One contract at a time; each bucket is counted once across its tapes.

    An arrival at the cutoff is still late (strictly-before availability).
    HUGEINT subtraction avoids unsigned underflow and cutoff overflow.
    HKEX returns no capture-lateness metric, not a misleading zero rate.
    """
    reliable = CAPTURE if provider == "databento" else "FALSE"
    # Group only the maximum reliable overrun per bar. Print/volume totals
    # are computed independently to keep the hash aggregate state narrow.
    source = f"""
        SELECT ts_event // {width} AS bucket, size,
          CASE WHEN {reliable} THEN
            ts_recv::HUGEINT - ((ts_event::HUGEINT // {width})+1)*{width}
          ELSE NULL END AS overrun
        FROM clock_prints WHERE {ELIGIBLE}
    """
    bar_columns = ["count(*)", "count(max_overrun)"]
    bar_columns += [f"count(*) FILTER (WHERE max_overrun >= {g})" for g in GRACE_NS]
    bars = con.execute(f"""
        SELECT {', '.join(bar_columns)} FROM (
          SELECT bucket, max(overrun) AS max_overrun FROM ({source}) q
          GROUP BY bucket
        ) b
    """).fetchone()
    total_bars, reliable_bars = map(int,bars[:2])
    if provider != "databento":
        return dict(bars=total_bars, bars_with_reliable_prints=0, cutoffs=None)
    values = con.execute(
        "SELECT "+", ".join(_pair_sql(f"overrun >= {g}") for g in GRACE_NS)+
        f" FROM ({source}) q").fetchone()
    cutoffs = {str(g): dict(**pair(*values[2*i:2*i+2]), affected_bars=int(bars[2+i]))
               for i,g in enumerate(GRACE_NS)}
    for metric in ("count","volume","affected_bars"):
        series = [cutoffs[str(g)][metric] for g in GRACE_NS]
        require(all(a >= b >= 0 for a,b in zip(series,series[1:])),
                f"Nonmonotone grace-period {metric}")
    require(cutoffs["0"]["affected_bars"] <= reliable_bars <= total_bars,
            "Affected bar reconciliation")
    return dict(bars=total_bars,bars_with_reliable_prints=reliable_bars,cutoffs=cutoffs)


def _sum_nested(items):
    """Exact additive counters; null marks an unsupported metric."""
    first = items[0]
    if first is None:
        require(all(x is None for x in items),"Mixed clock semantics")
        return None
    if isinstance(first,dict):
        require(all(set(x)==set(first) for x in items),"Inconsistent counter keys")
        return {key:_sum_nested([x[key] for x in items]) for key in first}
    return sum(items)


def _distribution(con, root, tapes, provider):
    """Pool prints, never average per-contract or per-product quantiles.

    quantile_disc is the empirical discrete order statistic, not interpolation.
    Quantile probabilities are SQL constants; timestamp values stay HUGEINT.
    """
    population = CAPTURE if provider=="databento" else DESCRIPTIVE
    label = ("eligible_reliable_capture" if provider=="databento"
             else "eligible_nonzero_event_send")
    result = dict(population=label, unit="ns", count=0,
                  min=None,p50=None,p90=None,p99=None,p999=None,max=None)
    nonempty = [t for t in tapes if t.row_count]
    if not nonempty:
        return result
    row = con.execute(f"""
        SELECT count(*), min(delta), quantile_disc(delta,[0.5,0.9,0.99,0.999]), max(delta)
        FROM (
          SELECT ts_recv::HUGEINT-ts_event::HUGEINT AS delta
          FROM read_parquet(?, hive_partitioning=false)
          WHERE ({ELIGIBLE}) AND ({population})
        ) q
    """, [_paths(root,nonempty)]).fetchone()
    result["count"] = int(row[0])
    if row[0]:
        result.update(min=int(row[1]),max=int(row[3]),
                      **{k:int(v) for k,v in zip(PERCENTILES,row[2])})
    return result


def _rates(profile, provider):
    """Rates use the explicitly reported population as denominator.

    Integer numerators/denominators remain authoritative; floats are for display.
    """
    population = profile["population"]
    for interval, metrics in profile["intervals"].items():
        if metrics["cutoffs"] is None:
            continue
        for row in metrics["cutoffs"].values():
            for field, den, label in (
                ("count",population["reliable"]["count"],"print_fraction_reliable"),
                ("volume",population["reliable"]["volume"],"volume_fraction_reliable"),
                ("affected_bars",metrics["bars_with_reliable_prints"],"bar_fraction_reliable"),
                ("affected_bars",metrics["bars"],"bar_fraction_all_eligible"),
            ):
                row[label] = row[field]/den if den else None
    return profile


def _contract(con,root,tapes,provider):
    """Load projected data for a single contract and reconcile per-file footers."""
    con.execute("DROP TABLE IF EXISTS clock_prints")
    nonempty = [t for t in tapes if t.row_count]
    if nonempty:
        con.execute("""
            CREATE TEMP TABLE clock_prints AS
            SELECT ts_event,ts_recv,price,size,flags,norm_flags,filename
            FROM read_parquet(?,filename=true,hive_partitioning=false)
        """, [_paths(root,nonempty)])
    else:
        con.execute("""
            CREATE TEMP TABLE clock_prints (
              ts_event UBIGINT, ts_recv UBIGINT, price BIGINT, size UINTEGER,
              flags UTINYINT, norm_flags USMALLINT, filename VARCHAR
            )
        """)
    # Reject null projected fields and reconcile row/volume totals for each tape,
    # including the zero-row files covered by independent footer discovery.
    totals = con.execute("""
        SELECT filename,count(*),sum(size::HUGEINT),
               count(*) FILTER (WHERE ts_event IS NULL OR ts_recv IS NULL OR
                  price IS NULL OR size IS NULL OR flags IS NULL OR norm_flags IS NULL)
        FROM clock_prints GROUP BY filename
    """).fetchall()
    actual = {Path(p).relative_to(root).as_posix():(int(n),int(v),int(bad))
              for p,n,v,bad in totals}
    require(actual == {t.path:(t.row_count,t.volume,0) for t in nonempty},
            "Projected tape count/volume/null reconciliation failed")
    population = _population(con,provider)
    intervals = {name:_cutoffs(con,width,provider) for name,width in WIDTHS.items()}
    for name, metrics in intervals.items():
        require(metrics["bars"] <= population["eligible"]["count"],"Too many bars")
        if metrics["cutoffs"] is not None:
            zero = metrics["cutoffs"]["0"]
            require(zero["count"] <= population["reliable"]["count"] and
                    zero["volume"] <= population["reliable"]["volume"],"Late totals exceed reliable")
    con.execute("DROP TABLE clock_prints")
    return dict(population=population,intervals=intervals)


def _aggregate(con,root,tapes,profiles,provider):
    result = _sum_nested(profiles)
    distribution = _distribution(con,root,tapes,provider)
    population = result["population"]
    expected = population["reliable" if provider=="databento" else "descriptive_nonzero"]["count"]
    require(distribution["count"] == expected,"Distribution population mismatch")
    result["clock_delta"] = distribution
    result["tapes"] = len(tapes)
    result["contracts"] = len({t.contract for t in tapes})
    return _rates(result,provider)


def audit(root,manifest):
    started = time.perf_counter()
    report = dict(status="FAIL", scope="observed full Trades Only corpus",
                  manifest_sha256=digest(manifest), intervals=list(WIDTHS),
                  grace_ns=list(GRACE_NS),
                  cutoff_rule="ts_recv >= ts_end + grace_ns",
                  capture_providers=["databento"], quantile_method="DuckDB quantile_disc",
                  started_at_utc=datetime.now(timezone.utc).isoformat())
    try:
        root = Path(root).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="destiny-ohlcv-clock-audit-") as scratch:
            with duckdb.connect(config={"threads":1,"memory_limit":"512MB",
                                        "temp_directory":scratch}) as con:
                print("[clock-audit] Independent corpus discovery",file=sys.stderr,flush=True)
                records,snapshot = discover(root,con)
                _, evidence = verify_manifest(manifest,root,records)
                report["corpus"] = evidence["corpus"]
                report["corpus_revisions_sha256"] = digest([
                    t.revision() for t in sorted(records.values(),key=lambda x:x.path)])
                report["discovery_seconds"] = time.perf_counter()-started
                grouped = defaultdict(list)
                for t in records.values():
                    grouped[t.product,t.contract].append(t)
                by_product = defaultdict(list)
                by_provider = defaultdict(list)
                contract_rows = []
                for (product,contract),tapes in sorted(grouped.items()):
                    provider = tapes[0].provider
                    require(all(t.provider==provider for t in tapes),"Mixed contract providers")
                    metrics = _contract(con,root,tapes,provider)
                    by_product[product].append((tapes,metrics))
                    by_provider[provider].append((tapes,metrics))
                    contract_rows.append(dict(product=product,contract=contract,provider=provider,
                                              tapes=len(tapes),**metrics))
                def aggregate(groups,label):
                    result = {}
                    for key,items in sorted(groups.items()):
                        print(f"[clock-audit] {label} {key}: pooled quantiles",
                              file=sys.stderr,flush=True)
                        tapes = [t for subset,_ in items for t in subset]
                        profiles = [m for _,m in items]
                        result[key] = _aggregate(con,root,tapes,profiles,tapes[0].provider)
                    return result
                products = aggregate(by_product,"product")
                providers = aggregate(by_provider,"provider")
                require(sum(x["population"]["target"]["count"] for x in providers.values()) ==
                        report["corpus"]["prints"],"Full corpus row reconciliation")
                require(sum(x["population"]["target"]["volume"] for x in providers.values()) ==
                        sum(t.volume for t in records.values()),"Full corpus volume reconciliation")
                require(scan_paths(root)==snapshot,"Source inventory changed during audit")
                # Include contract-level additive evidence without pooling clock
                # semantics across providers. Product/provider rates are pooled.
                report.update(by_product=products,by_provider=providers,
                              by_contract=contract_rows,status="PASS")
    except KeyboardInterrupt:
        report.update(status="INTERRUPTED",error="Operator interruption")
    except Exception as exc:
        report["error"]=f"{type(exc).__name__}: {exc}"
    report.update(elapsed_seconds=time.perf_counter()-started,
                  peak_rss_bytes=_peak_rss_bytes(),
                  ended_at_utc=datetime.now(timezone.utc).isoformat())
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest",type=Path,required=True)
    parser.add_argument("--data-root",type=Path,default=DATA_ROOT)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text())
    repo = Path(__file__).resolve().parents[2]
    commit = subprocess.check_output(["git","rev-parse","HEAD"],cwd=repo,text=True).strip()
    dirty = bool(subprocess.check_output(["git","status","--porcelain"],cwd=repo,text=True).strip())
    report = audit(args.data_root,manifest)
    report.update(git_commit=commit,git_dirty=dirty,duckdb_version=duckdb.__version__,
                  pyarrow_version=pa.__version__)
    print(json.dumps(report,indent=2,sort_keys=True,allow_nan=False))
    print(f"[clock-audit] {report['status']}",file=sys.stderr)
    return 0 if report["status"]=="PASS" else 2


if __name__=="__main__":
    raise SystemExit(main())
