"""Independent OHLCV V1 tape-to-bar qualification using DuckDB and Arrow.

No production temporal index, aggregation, metadata parser, or validator.
Shared canonical path and physical fingerprint helpers are intentional.
DuckDB uses integer nanoseconds and HUGEINT accumulators; Python Fraction
performs exact half-even VWAP rounding. All market-data operations are read-only.
"""
from __future__ import annotations

from collections import defaultdict, Counter
from dataclasses import dataclass, asdict
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.paths import partition_path, product_from_contract, product_config
from DestinyResearch.data.common.atomic import check_partition_path
from DestinyResearch.data.common.lineage import (
    SourceStat, fingerprint_source, assert_source_unchanged, assert_source_path_unchanged,
)
from qualify_trades import _TAPE_SCHEMA


DAY_NS = 86_400_000_000_000
EPOCH = date(1970, 1, 1)
WIDTHS = {"1s": 10**9, "1m": 60*10**9, "1d": DAY_NS}
MAX_DAY_END = ((2**64-1)//DAY_NS)*DAY_NS
MAX_DECIMAL = 10**38-1
BAR_SCHEMA = pa.schema([
    pa.field("ts_start", pa.uint64(), nullable=False),
    pa.field("ts_end", pa.uint64(), nullable=False),
    *(pa.field(k, pa.int64(), nullable=False) for k in ("open", "high", "low", "close")),
    pa.field("volume", pa.uint64(), nullable=False),
    pa.field("n_trades", pa.uint64(), nullable=False),
    pa.field("vwap", pa.int64(), nullable=False),
    pa.field("price_size_sum", pa.decimal128(38, 0), nullable=False),
    *(pa.field(k, pa.uint64(), nullable=False) for k in (
        "buy_volume", "sell_volume", "unknown_volume", "max_ts_recv",
        "n_late_trades", "late_volume", "n_unreliable_ts_recv")),
])
POPULATIONS = ("scanned", "target", "eligible", "excluded", "late",
               "excluded.undefined_price", "excluded.zero_size", "excluded.snapshot")


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def metadata(reader):
    raw = reader.metadata.metadata or {}
    require(b"ARROW:schema" in raw, "Missing physical Arrow schema metadata")
    return {k.decode(): v.decode() for k,v in raw.items() if k.startswith(b"destiny.")}


def number(meta, key):
    value = meta["destiny."+key]
    require(re.fullmatch(r"0|[1-9][0-9]*", value) is not None, f"Noncanonical counter {key}")
    return int(value)


def scan_paths(root):
    """Independently enumerate canonical tapes without following symlinks."""
    base = root/"derived"/"trades"
    for parent in (root/"derived", base):
        require(stat.S_ISDIR(parent.lstat().st_mode), f"Invalid directory {parent}")
    found = {}

    def onerror(exc):
        raise exc

    for folder, dirs, names in os.walk(base, followlinks=False, onerror=onerror):
        for name in dirs:
            require(stat.S_ISDIR((Path(folder)/name).lstat().st_mode),
                    f"Unexpected directory link: {folder}/{name}")
        for name in names:
            path = Path(folder)/name
            st = path.lstat()
            require(stat.S_ISREG(st.st_mode), f"Unexpected nonregular file: {path}")
            if path.suffix != ".parquet":
                continue
            match = re.fullmatch(r"(.+)_([0-9]{8})_trades\.parquet", name)
            require(match is not None, f"Noncanonical tape filename: {path}")
            contract, label = match.groups()
            day = date(int(label[:4]), int(label[4:6]), int(label[6:]))
            require(partition_path("trades", contract, day, root) == path,
                    f"Noncanonical tape path: {path}")
            found[path.relative_to(root).as_posix()] = (
                contract, day.isoformat(), SourceStat.from_stat(st))
    return dict(sorted(found.items()))


@dataclass(frozen=True)
class Tape:
    path: str
    contract: str
    physical_date: str
    product: str
    provider: str
    venue: str
    stat: SourceStat
    row_count: int
    volume: int
    mbo_rows: int
    sha256: str
    min_event: int | None
    max_event: int | None
    dates: dict[str, int]

    def revision(self):
        return dict(provider=self.provider, venue=self.venue, product=self.product,
                    contract=self.contract, physical_date=self.physical_date,
                    path=self.path, sha256=self.sha256, size_bytes=self.stat.size_bytes,
                    mtime_ns=self.stat.mtime_ns, row_count=self.row_count,
                    schema_version="1.0.0", contract_version="1.0.0", generator_version="1.0.0")


def _tape_footer(root, relative, identity):
    contract, day, snapshot = identity
    path = root/relative
    check_partition_path(root, path, allow_missing=False)
    with path.open("rb") as handle:
        fp = fingerprint_source(path, handle, data_root=root)
        require(fp.stat == snapshot, f"Tape changed: {relative}")
        with pq.ParquetFile(handle, page_checksum_verification=True) as reader:
            require(reader.schema_arrow.equals(_TAPE_SCHEMA, check_metadata=False),
                    f"Invalid Trades Only V1 schema: {relative}")
            m = metadata(reader)
            for key, value in {
                "dataset": "trades", "source.dataset": "mbo",
                "schema_version": "1.0.0", "contract_version": "1.0.0",
                "generator.version": "1.0.0",
                "source.path": partition_path("mbo", contract, day, root).relative_to(root).as_posix(),
            }.items():
                require(m.get("destiny."+key) == value, f"Invalid tape footer {key}: {relative}")
            require(re.fullmatch(r"[0-9a-f]{64}", m["destiny.source.sha256"]) is not None,
                    f"Invalid upstream SHA: {relative}")
            count, volume, mbo_rows = (number(m, key) for key in
                                       ("trade_count", "trade_volume", "source.row_count"))
            require(count == reader.metadata.num_rows and count <= mbo_rows,
                    f"Tape row count mismatch: {relative}")
        assert_source_unchanged(path, handle, fp)
    assert_source_path_unchanged(path, fp)
    return fp.sha256, count, volume, mbo_rows


def discover(root, con, *, files_per_query=128):
    """Full independent projected SQL discovery, including empty footer keys."""
    root = Path(root).resolve(strict=True)
    found = scan_paths(root)
    require(bool(found), "No canonical Trades Only tapes")
    records = {}
    paths = list(found)
    for offset in range(0, len(paths), files_per_query):
        group = paths[offset:offset+files_per_query]
        # Integer division only; no timestamp conversion or floating arithmetic.
        rows = con.execute("""
            SELECT filename, ts_event // 86400000000000 AS day_index,
                   count(*), min(ts_event), max(ts_event)
            FROM read_parquet(?, filename=true, hive_partitioning=false)
            GROUP BY filename, day_index ORDER BY filename, day_index
        """, [[str(root/p) for p in group]]).fetchall()
        by_file = defaultdict(list)
        for filename, day_index, count, low, high in rows:
            require(day_index is not None and 0 <= low <= high < MAX_DAY_END,
                    f"Invalid projected timestamp: {filename}")
            by_file[Path(filename).relative_to(root).as_posix()].append(
                ((EPOCH+timedelta(days=int(day_index))).isoformat(), int(count), int(low), int(high)))
        require(set(by_file) <= set(group), "Unexpected DuckDB filename")
        for relative in group:
            identity = found[relative]
            sha, count, volume, mbo_rows = _tape_footer(root, relative, identity)
            parts = by_file.get(relative, [])
            require(sum(p[1] for p in parts) == count, f"Temporal count mismatch: {relative}")
            contract, day, snapshot = identity
            product = product_from_contract(contract)
            config = product_config(product)
            records[relative] = Tape(relative, contract, day, product, config["provider"],
                                    config["exchange"], snapshot, count, volume, mbo_rows,
                                    sha,
                                    min((p[2] for p in parts), default=None),
                                    max((p[3] for p in parts), default=None),
                                    {p[0]:p[1] for p in parts})
    require(scan_paths(root) == found, "Corpus inventory changed during independent scan")
    return records, found


def target_catalog(records):
    """Independent target dates and conservative dependency coverage."""
    grouped = defaultdict(list)
    for t in records.values():
        grouped[t.contract].append(t)
    targets = {}
    for contract, tapes in sorted(grouped.items()):
        dates = sorted({d for t in tapes for d in (t.physical_date, *t.dates)})
        for day in dates:
            lo = (date.fromisoformat(day)-EPOCH).days*DAY_NS
            targets[contract, day] = sorted(
                (t for t in tapes if t.physical_date == day or
                 (t.min_event is not None and t.min_event < lo+DAY_NS and t.max_event >= lo)),
                key=lambda t: t.physical_date)
    return targets


def verify_manifest(manifest, root, records):
    """Verify C.1 corpus facts and every exact approved dependency identity."""
    require(manifest["status"] == "PASS" and manifest["discovery_complete"]
            and not manifest["issues"], "C.1 manifest not successful")
    require(Path(manifest["data_root"]).resolve(strict=True) == root, "Manifest root mismatch")
    require(manifest["intervals"] == list(WIDTHS), "Unexpected campaign intervals")
    targets = target_catalog(records)
    expected = dict(tapes=len(records), prints=sum(t.row_count for t in records.values()),
                    bytes=sum(t.stat.size_bytes for t in records.values()),
                    contracts=len({t.contract for t in records.values()}),
                    expected_utc_keys=len(targets), expected_partitions=len(targets)*len(WIDTHS))
    require(manifest["corpus"] == expected, "Independent corpus totals differ from C.1")
    products = defaultdict(list)
    for t in records.values():
        products[t.product].append(t)
    require(set(products) == set(manifest["by_product"]), "Product coverage mismatch")
    by_product = {}
    for product, tapes in sorted(products.items()):
        offsets = Counter((date.fromisoformat(d)-date.fromisoformat(t.physical_date)).days
                          for t in tapes for d in t.dates)
        keys = [(key,deps) for key,deps in targets.items() if deps[0].product == product]
        profile = dict(
            provider=tapes[0].provider, tapes=len(tapes),
            prints=sum(t.row_count for t in tapes), bytes=sum(t.stat.size_bytes for t in tapes),
            empty_tapes=sum(t.row_count == 0 for t in tapes),
            cross_label_tapes=sum(any(d != t.physical_date for d in t.dates) for t in tapes),
            multi_event_date_tapes=sum(len(t.dates)>1 for t in tapes),
            tape_date_offset_counts={str(k):v for k,v in sorted(offsets.items())},
            max_abs_offset_days=max(map(abs, offsets),default=0),
            expected_utc_keys=len(keys),
            multi_dependency_keys=sum(len(deps)>1 for _,deps in keys),
            multi_contributing_keys=sum(sum(key[1] in t.dates for t in deps)>1
                                        for key,deps in keys),
            anchor_only_keys=sum(not any(key[1] in t.dates for t in deps) for key,deps in keys))
        require(profile == manifest["by_product"][product], f"C.1 temporal profile mismatch: {product}")
        by_product[product] = profile
    by_key = {(t.contract,t.physical_date):t for t in records.values()}
    for baseline in manifest["baselines"]:
        t = by_key[baseline["contract"],baseline["physical_date"]]
        require(t.sha256 == baseline["sha256"] and t.row_count == baseline["prints"]
                and sorted({t.physical_date,*t.dates}) == baseline["utc_dates"],
                "RD.5.C baseline changed since C.1")
    selected = {}
    for item in manifest["canaries"]:
        key = item["contract"],item["utc_date"]
        require(key not in selected and key in targets, "Duplicate or unknown canary key")
        deps = targets[key]
        require(item["intervals"] == list(WIDTHS) and item["product"] == deps[0].product
                and item["provider"] == deps[0].provider, "Canary identity mismatch")
        expected_deps = [dict(path=t.path, physical_date=t.physical_date, sha256=t.sha256,
                              tape_rows=t.row_count, target_prints=t.dates.get(key[1],0),
                              physical_anchor=t.physical_date == key[1],
                              min_ts_event=t.min_event,max_ts_event=t.max_event) for t in deps]
        require(expected_deps == item["dependencies"]
                and item["dependency_count"] == len(deps)
                and item["target_prints"] == sum(t.dates.get(key[1],0) for t in deps)
                and item["contributing_tapes"] == sum(key[1] in t.dates for t in deps),
                f"Canary dependencies differ: {key}")
        selected[key] = deps
    require(bool(selected) and len(selected) == manifest["selected_utc_keys"]
            and len(selected)*len(WIDTHS) == manifest["selected_partitions"]
            and len({t.path for deps in selected.values() for t in deps}) ==
                manifest["selected_unique_tapes"], "Canary cardinality mismatch")
    return selected, dict(corpus=expected, by_product=by_product)


def validate_tape_rows(root, t, batch_size):
    """Verify physical order, nullability and exact tape volume independently."""
    path = root/t.path
    with path.open("rb") as handle:
        fp = fingerprint_source(path, handle, data_root=root)
        require(fp.sha256 == t.sha256 and fp.stat == t.stat, f"Changed tape: {t.path}")
        with pq.ParquetFile(handle, page_checksum_verification=True) as reader:
            count = volume = 0
            previous = -1
            for batch in reader.iter_batches(batch_size=batch_size, use_threads=False):
                require(all(c.null_count == 0 for c in batch.columns), "Null tape field")
                sides = batch.column("side").dictionary_decode()
                require(set(sides.to_pylist()) <= {"BID","ASK","NONE"}, "Invalid aggressor side")
                idx = batch.column("source_row_index").to_numpy(zero_copy_only=True)
                if len(idx):
                    require(int(idx[0]) > previous and int(idx[-1]) < t.mbo_rows
                            and bool(np.all(idx[1:] > idx[:-1])), "Nonmonotonic source ordinals")
                    previous = int(idx[-1])
                sizes = batch.column("size").to_numpy(zero_copy_only=True)
                # CLI caps batch size at 1M, so each uint64 reduction is exact.
                volume += int(sizes.sum(dtype=np.uint64))
                count += len(idx)
            require(count == t.row_count and volume == t.volume, f"Tape totals differ: {t.path}")
        assert_source_unchanged(path, handle, fp)
    assert_source_path_unchanged(path, fp)


def _sql_rows(con, root, deps, lo, hi, width):
    """Materialize only projected columns of one canary in a bounded DuckDB session."""
    con.execute("DROP TABLE IF EXISTS candidate_prints")
    reliable = "ts_recv <> 0 AND ts_recv >= ts_event AND (flags & 8) = 0" if (
        deps[0].provider == "databento") else "FALSE"
    con.execute(f"""
        CREATE TEMP TABLE candidate_prints AS
        SELECT *, (ts_event >= {lo} AND ts_event < {hi}) AS in_target,
          (price = 9223372036854775807) AS bad_price,
          (size = 0) AS bad_size, ((flags & 32) <> 0) AS snapshot,
          ({reliable}) AS reliable,
          (ts_event // {width}) * {width} AS bucket
        FROM (
          SELECT CAST(ts_event AS HUGEINT) ts_event, CAST(ts_recv AS HUGEINT) ts_recv,
                 price, CAST(size AS HUGEINT) size, side, flags, source_row_index, filename
          FROM read_parquet(?, filename=true, hive_partitioning=false)
        )
    """, [[str(root/t.path) for t in deps]])
    eligible = "in_target AND NOT (bad_price OR bad_size OR snapshot)"
    excluded = "in_target AND (bad_price OR bad_size OR snapshot)"
    late = f"({eligible}) AND reliable AND ts_recv >= bucket + {width}"
    conditions = ("TRUE","in_target",eligible,excluded,late,
                  "in_target AND bad_price","in_target AND bad_size","in_target AND snapshot")
    columns = []
    for condition in conditions:
        columns.extend((f"count(*) FILTER (WHERE {condition})",
                        f"coalesce(sum(size) FILTER (WHERE {condition}),0)"))
    columns.append(f"count(*) FILTER (WHERE ({eligible}) AND NOT reliable)")
    values = con.execute("SELECT "+", ".join(columns)+" FROM candidate_prints").fetchone()
    stats = {name:dict(count=int(values[i*2]),volume=int(values[i*2+1]))
             for i,name in enumerate(POPULATIONS)}
    stats["n_unreliable_ts_recv"] = int(values[-1])
    require(stats["scanned"]["count"] == sum(t.row_count for t in deps)
            and stats["scanned"]["volume"] == sum(t.volume for t in deps),
            "SQL scanned population differs from tape footers")
    for field in ("count","volume"):
        require(stats["target"][field] == stats["eligible"][field]+stats["excluded"][field],
                "Independent exclusion union mismatch")
    # Canonical filename order within a single contract equals physical date
    # order; source_row_index then breaks equal event timestamp ties.
    cursor = con.execute(f"""
        SELECT bucket, bucket+{width},
               first(price ORDER BY ts_event, filename, source_row_index),
               max(price), min(price),
               last(price ORDER BY ts_event, filename, source_row_index),
               sum(size), count(*), sum(CAST(price AS HUGEINT)*size),
               coalesce(sum(size) FILTER (WHERE side='BID'),0),
               coalesce(sum(size) FILTER (WHERE side='ASK'),0),
               coalesce(sum(size) FILTER (WHERE side='NONE'),0),
               max(ts_recv),
               count(*) FILTER (WHERE reliable AND ts_recv >= bucket+{width}),
               coalesce(sum(size) FILTER (WHERE reliable AND ts_recv >= bucket+{width}),0),
               count(*) FILTER (WHERE NOT reliable)
        FROM candidate_prints WHERE {eligible}
        GROUP BY bucket ORDER BY bucket
    """)
    return stats, cursor


def expected_rows(cursor):
    while True:
        batch = cursor.fetchmany(4096)
        if not batch:
            break
        for row in batch:
            row = tuple(map(int,row))
            numerator, volume = row[8],row[6]
            require(0 < volume < 2**64 and abs(numerator) <= MAX_DECIMAL,
                    "OHLCV independent arithmetic overflow")
            vwap = round(Fraction(numerator,volume))
            yield row[:8]+(vwap,)+row[8:]


def _check_footer(reader, deps, contract, day, interval, stats, bar_count):
    require(reader.schema_arrow.equals(BAR_SCHEMA, check_metadata=False),
            "OHLCV physical schema mismatch")
    m = metadata(reader)
    first = deps[0]
    identity = dict(dataset="ohlcv", schema_version="1.0.0", contract_version="1.0.1",
                    **{"generator.version":"1.0.1","source.dataset":"trades"},
                    contract=contract, utc_date=day, interval_ns=str(WIDTHS[interval]),
                    provider=first.provider, product=first.product, venue=first.venue)
    for key,value in identity.items():
        require(m.get("destiny."+key) == value, f"OHLCV footer mismatch: {key}")
    require(re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}",m["destiny.generator.git_commit"]) is not None,
            "Malformed OHLCV generator commit")
    require(datetime.fromisoformat(m["destiny.generated_at_utc"]).utcoffset() == timedelta(0),
            "Non-UTC generation timestamp")
    stored = json.loads(m["destiny.source.dependencies"])
    require(isinstance(stored,list) and all(isinstance(x,dict) and
            type(x.get("mtime_ns")) is int for x in stored), "Invalid recorded dependency manifest")
    require(canonical_json(stored) == m["destiny.source.dependencies"]
            and digest(stored) == m["destiny.source.dependencies_sha256"],
            "Dependency manifest integrity mismatch")
    revisions = [{k:v for k,v in x.items() if k!="mtime_ns"} for x in stored]
    expected = [{k:v for k,v in t.revision().items() if k!="mtime_ns"} for t in deps]
    require(revisions == expected and digest(revisions) == m["destiny.source.revisions_sha256"],
            "Independent dependency revision mismatch")
    require(number(m,"source.count") == len(deps)
            and number(m,"bar_count") == bar_count == reader.metadata.num_rows,
            "OHLCV footer count mismatch")
    for name in POPULATIONS:
        for field in ("count","volume"):
            require(number(m,name+"."+field) == stats[name][field],
                    f"OHLCV exact counter mismatch: {name}.{field}")
    require(number(m,"n_unreliable_ts_recv") == stats["n_unreliable_ts_recv"],
            "Unreliable clock count mismatch")
    keys = set(identity)|{"generator.git_commit","generated_at_utc","source.dependencies",
                         "source.dependencies_sha256","source.revisions_sha256","source.count",
                         "bar_count","n_unreliable_ts_recv"}
    keys.update(f"{p}.{f}" for p in POPULATIONS for f in ("count","volume"))
    require(set(m) == {"destiny."+k for k in keys}, "Unexpected OHLCV metadata keys")
    return m["destiny.generator.git_commit"], m["destiny.source.revisions_sha256"]


def qualify_partition(root, con, contract, day, interval, deps, *, batch_size=100_000):
    """Compare every field of every bar against independent ordered SQL results."""
    from itertools import zip_longest
    started = time.perf_counter()
    report = dict(contract=contract, utc_date=day, interval=interval, status="FAIL")
    try:
        width = WIDTHS[interval]
        lo = (date.fromisoformat(day)-EPOCH).days*DAY_NS
        require(0 <= lo < lo+DAY_NS <= MAX_DAY_END, "Invalid target UTC day")
        stats, cursor = _sql_rows(con, root, deps, lo, lo+DAY_NS,width)
        require(stats["target"]["count"] == sum(t.dates.get(day,0) for t in deps),
                "SQL target population differs from independent discovery")
        path = partition_path("ohlcv",contract,day,root,interval=interval)
        check_partition_path(root,path,allow_missing=False)
        with path.open("rb") as handle:
            fp = fingerprint_source(path,handle,data_root=root)
            with pq.ParquetFile(handle,page_checksum_verification=True) as reader:
                require(reader.schema_arrow.equals(BAR_SCHEMA,check_metadata=False), "OHLCV schema mismatch")
                actual = (tuple(row[k] for k in BAR_SCHEMA.names)
                          for batch in reader.iter_batches(batch_size=batch_size,use_threads=False)
                          for row in batch.to_pylist())
                count = 0
                totals = dict(n_trades=0,volume=0,n_late_trades=0,late_volume=0,n_unreliable_ts_recv=0)
                for expected, observed in zip_longest(expected_rows(cursor),actual):
                    require(expected is not None and observed is not None, "Missing or extra OHLCV bar")
                    for name,left,right in zip(BAR_SCHEMA.names,expected,observed):
                        require(left == right, f"Bar {expected[0]} field {name}: expected {left}, got {right}")
                    for field in totals:
                        totals[field] += int(observed[BAR_SCHEMA.get_field_index(field)])
                    count += 1
                require(totals == dict(n_trades=stats["eligible"]["count"],volume=stats["eligible"]["volume"],
                                       n_late_trades=stats["late"]["count"],late_volume=stats["late"]["volume"],
                                       n_unreliable_ts_recv=stats["n_unreliable_ts_recv"]),
                        "Independent output totals mismatch")
                commit,revision = _check_footer(reader,deps,contract,day,interval,stats,count)
            assert_source_unchanged(path,handle,fp)
        assert_source_path_unchanged(path,fp)
        for t in deps:
            require(SourceStat.from_stat((root/t.path).lstat()) == t.stat, f"Changed tape: {t.path}")
        report.update(status="PASS",bars=count,statistics=stats,output_sha256=fp.sha256,
                      output_bytes=fp.stat.size_bytes,generator_commit=commit,revisions_sha256=revision)
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        con.execute("DROP TABLE IF EXISTS candidate_prints")
    report["elapsed_seconds"] = time.perf_counter()-started
    return report
