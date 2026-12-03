"""Normative multi-source OHLCV lineage and footer integrity tests."""
from dataclasses import asdict, replace
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import GeneratorIdentity, fingerprint_source
from DestinyResearch.data.derived.ohlcv_aggregation import AggregationStatistics, CountVolume
from DestinyResearch.data.derived.ohlcv_metadata import (
    IncompatibleVersionError, OHLCV_GENERATOR_VERSION, TapeDependency,
    dependency_manifest, ohlcv_footer_metadata, parse_ohlcv_metadata,
    read_ohlcv_footer, tape_source_lineage,
)
from DestinyResearch.data.derived.schemas import OHLCV_SCHEMA, TRADES_SCHEMA
from DestinyResearch.data.paths import partition_path


DAY = "2025-10-01"
D = (date(2025, 10, 1) - date(1970, 1, 1)).days * 86_400_000_000_000
NOW = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
GEN = GeneratorIdentity("1.0.1", "a"*40)


def dep(day=DAY, *, rows=3, contract="ESZ25"):
    provider, venue, product = ("HKEX", "HKEX", "HSI") if contract == "HSIG26" else (
        "databento", "CME", "ES")
    label = day.replace("-", "")
    path = (f"derived/trades/provider={provider}/venue={venue}/product={product}/"
            f"contract={contract}/year={day[:4]}/month={day[5:7]}/{contract}_{label}_trades.parquet")
    return TapeDependency(provider, venue, product, contract, day, path,
                          "b"*64, 100, -1, rows, "1.0.0", "1.0.0", "1.0.0")


def stats():
    # 5 scanned prints, 4 on the target day; two excluded (reason overlap).
    return AggregationStatistics(
        scanned=CountVolume(5, 16), target=CountVolume(4, 12),
        eligible=CountVolume(2, 9), excluded=CountVolume(2, 3),
        by_reason=(("undefined_price", CountVolume(1, 3)),
                   ("zero_size", CountVolume(1, 0)),
                   ("snapshot", CountVolume(2, 3))),
        late=CountVolume(1, 4), n_unreliable_ts_recv=1, source_count=2)


def encode(**kwargs):
    arguments = dict(contract="ESZ25", utc_date=DAY, interval="1m",
                     dependencies=[dep(), dep("2025-10-02", rows=2)],
                     generator=GEN, stats=stats(), bar_count=1, generated_at_utc=NOW)
    arguments.update(kwargs)
    return ohlcv_footer_metadata(**arguments)


def parse(metadata):
    return parse_ohlcv_metadata(metadata, contract="ESZ25", utc_date=DAY, interval="60s")


def test_canonical_manifest_order_hash_and_revision():
    a, b = dep(), dep("2025-10-02", rows=2)
    manifest = dependency_manifest("ESZ25", [b, a])
    expected_json = json.dumps([asdict(a), asdict(b)], sort_keys=True,
                               separators=(",", ":"), ensure_ascii=False)
    assert manifest.dependencies == (a, b)
    assert manifest.canonical_json == expected_json
    assert manifest.sha256 == hashlib.sha256(expected_json.encode("utf-8")).hexdigest()
    assert manifest == dependency_manifest("ESZ25", [a, b])
    touched = dependency_manifest("ESZ25", [replace(a, mtime_ns=10), b])
    assert touched.sha256 != manifest.sha256
    assert touched.revisions_sha256 == manifest.revisions_sha256
    logical = [{k: v for k, v in asdict(item).items() if k != "mtime_ns"} for item in (a, b)]
    encoded = json.dumps(logical, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    assert manifest.revisions_sha256 == hashlib.sha256(encoded.encode()).hexdigest()
    assert dependency_manifest("ESZ25", [replace(a, sha256="d"*64), b]).revisions_sha256 != manifest.revisions_sha256
    for changed in (replace(a, sha256="c"*64), replace(a, mtime_ns=10),
                    replace(a, size_bytes=101), replace(a, row_count=2)):
        assert dependency_manifest("ESZ25", [changed, b]).sha256 != manifest.sha256


@pytest.mark.parametrize("changes,error", [
    ({"provider": "DATABENTO"}, "identity"),
    ({"venue": "HKEX"}, "identity"),
    ({"product": "HSI"}, "identity"),
    ({"physical_date": "20251001"}, "physical date"),
    ({"path": "/absolute/trades.parquet"}, "path"),
    ({"path": "../bad.parquet"}, "path"),
    ({"sha256": "B"*64}, "SHA-256"),
    ({"size_bytes": 0}, "zero bytes"),
    ({"mtime_ns": True}, "mtime"),
    ({"row_count": True}, "row count"),
    ({"row_count": -1}, "row count"),
    ({"schema_version": "1"}, "Malformed"),
    ({"contract_version": "2.0.0"}, "Unapproved"),
    ({"generator_version": "1.0.1"}, "Unapproved"),
])
def test_bad_dependency(changes, error):
    with pytest.raises(ValueError, match=error):
        replace(dep(), **changes)


def test_dependency_row_count_overflow():
    with pytest.raises(OverflowError, match="uint64"):
        replace(dep(), row_count=2**64)


def test_duplicate_missing_and_foreign_dependencies():
    a = dep()
    for values, error in [([], "At least one"), ([a, a], "Duplicate"),
                          ([a, dep(contract="HSIG26")], "mix contracts")]:
        with pytest.raises(ValueError, match=error):
            dependency_manifest("ESZ25", values)


def test_metadata_roundtrip():
    m = encode()
    assert m == encode(dependencies=[dep("2025-10-02", rows=2), dep()], interval=60)
    footer = parse(m)
    assert footer.stats == stats()
    assert footer.manifest.dependencies == (dep(), dep("2025-10-02", rows=2))
    assert footer.interval_ns == 60_000_000_000
    assert footer.utc_date == date(2025, 10, 1)
    assert footer.generator == GEN
    assert footer.generated_at_utc == NOW
    assert footer.bar_count == 1
    assert OHLCV_GENERATOR_VERSION == "1.0.1"
    assert m["destiny.eligible.count"] == "2"
    assert m["destiny.excluded.snapshot.count"] == "2"


@pytest.mark.parametrize("key,value", [
    ("destiny.dataset", "trades"), ("destiny.source.dataset", "mbo"),
    ("destiny.provider", "HKEX"), ("destiny.venue", "EUREX"),
    ("destiny.product", "HSI"), ("destiny.contract", "ESH26"),
    ("destiny.utc_date", "20251001"), ("destiny.interval_ns", "60000000001"),
    ("destiny.generator.git_commit", "short"),
    ("destiny.generated_at_utc", "2026-12-03T10:00:00"),
    ("destiny.source.dependencies_sha256", "0"*64),
    ("destiny.source.revisions_sha256", "0"*64),
    ("destiny.source.dependencies", "{}"), ("destiny.source.count", "02"),
    ("destiny.source.count", "1"), ("destiny.scanned.count", "6"),
    ("destiny.scanned.volume", "11"), ("destiny.target.count", "3"),
    ("destiny.target.volume", "13"), ("destiny.eligible.count", "-2"),
    ("destiny.excluded.undefined_price.count", "3"),
    ("destiny.excluded.zero_size.volume", "1"),
    ("destiny.late.volume", "10"), ("destiny.n_unreliable_ts_recv", "2"),
    ("destiny.bar_count", "0"), ("destiny.bar_count", "3"),
])
def test_tampered_footer(key, value):
    with pytest.raises(ValueError):
        parse(dict(encode(), **{key: value}))


def test_metadata_key_set_and_versions():
    m = encode()
    del m["destiny.bar_count"]
    with pytest.raises(ValueError, match="metadata"):
        parse(m)
    with pytest.raises(ValueError, match="metadata"):
        parse(dict(encode(), **{"destiny.unexpected": "0"}))
    for key in ("schema_version", "contract_version", "generator.version"):
        with pytest.raises(IncompatibleVersionError):
            parse(dict(encode(), **{"destiny."+key: "9.0.0"}))


def test_noncanonical_json_rejected_even_with_matching_hash():
    m = encode()
    records = json.loads(m["destiny.source.dependencies"])
    canonical = m["destiny.source.dependencies"]
    invalid = [
        json.dumps(records, sort_keys=True),  # extra spaces
        json.dumps(list(reversed(records)), sort_keys=True, separators=(",", ":")),
        canonical.replace('"contract":"ESZ25"', '"contract":"ESZ25","contract":"ESZ25"', 1),
    ]
    for encoded in invalid:
        modified = dict(m, **{"destiny.source.dependencies": encoded,
                              "destiny.source.dependencies_sha256":
                                  hashlib.sha256(encoded.encode()).hexdigest()})
        with pytest.raises(ValueError, match="not canonical"):
            parse(modified)


def test_empty_and_hkex_diagnostics():
    empty = AggregationStatistics(
        CountVolume(), CountVolume(), CountVolume(), CountVolume(),
        tuple((name, CountVolume()) for name, _ in stats().by_reason),
        CountVolume(), 0, 1)
    m = encode(dependencies=[dep(rows=0)], stats=empty, bar_count=0)
    assert parse(m).bar_count == 0
    hk = replace(stats(), late=CountVolume(), n_unreliable_ts_recv=2)
    dependencies = [dep(contract="HSIG26"), dep("2025-10-02", rows=2, contract="HSIG26")]
    m = encode(contract="HSIG26", dependencies=dependencies, stats=hk)
    assert parse_ohlcv_metadata(m, contract="HSIG26", utc_date=DAY, interval="1m").stats == hk
    with pytest.raises(ValueError, match="capture lateness"):
        encode(contract="HSIG26", dependencies=dependencies, stats=stats())


def test_large_exact_cross_partition_counter():
    # Per-tape row counts fit uint64, cross-source audit totals need not.
    n = 2**64-1
    empty = replace(stats(), scanned=CountVolume(2*n, 2*n*2), target=CountVolume(),
                    eligible=CountVolume(), excluded=CountVolume(), late=CountVolume(),
                    by_reason=tuple((k, CountVolume()) for k, _ in stats().by_reason),
                    n_unreliable_ts_recv=0)
    m = encode(dependencies=[dep(rows=n), dep("2025-10-02", rows=n)], stats=empty, bar_count=0)
    assert parse(m).stats.scanned == empty.scanned


def test_bad_stats_at_encoding():
    for altered in (
        replace(stats(), by_reason=(stats().by_reason[0],)*3),
        replace(stats(), source_count=True),
        replace(stats(), excluded=CountVolume(2, 4)),
        replace(stats(), scanned=CountVolume(5, 13_000_000_000_000)),
    ):
        with pytest.raises(ValueError):
            encode(stats=altered)
    with pytest.raises(ValueError, match="UTC"):
        encode(generated_at_utc=NOW.replace(tzinfo=None))
    with pytest.raises(IncompatibleVersionError):
        encode(generator=GeneratorIdentity("2.0.0", "a"*40))


def test_real_ohlcv_footer_roundtrip_and_row_count(tmp_path):
    # A consistent footer is deliberately not a certificate of row values.
    m = encode()
    row = {name: 0 for name in OHLCV_SCHEMA.names}
    row.update(ts_start=D, ts_end=D+60_000_000_000, price_size_sum=Decimal(0))
    table = pa.Table.from_pylist([row], schema=OHLCV_SCHEMA).replace_schema_metadata(m)
    path = tmp_path / "ohlcv.parquet"
    pq.write_table(table, path, compression="zstd")
    assert read_ohlcv_footer(pq.read_metadata(path), contract="ESZ25", utc_date=DAY,
                             interval="1m") == parse(m)
    pq.write_table(table.slice(0, 0), path, compression="zstd")
    with pytest.raises(ValueError, match="row count"):
        read_ohlcv_footer(pq.read_metadata(path), contract="ESZ25", utc_date=DAY, interval="1m")
    pq.write_table(table.select(["ts_start"]), path)
    with pytest.raises(ValueError, match="physical Arrow schema"):
        read_ohlcv_footer(pq.read_metadata(path), contract="ESZ25", utc_date=DAY, interval="1m")


def test_source_footer_and_real_physical_fingerprint(tmp_path):
    contract = "ESZ25"
    path = partition_path("trades", contract, DAY, tmp_path)
    path.parent.mkdir(parents=True)
    # Independent V1 tape footer fixture. No upstream MBO file is needed to
    # validate immediate-source metadata and the physical tape fingerprint.
    mbo = partition_path("mbo", contract, DAY, tmp_path).relative_to(tmp_path).as_posix()
    metadata = {
        "destiny.dataset": "trades", "destiny.schema_version": "1.0.0",
        "destiny.contract_version": "1.0.0", "destiny.source.dataset": "mbo",
        "destiny.source.path": mbo, "destiny.source.sha256": "c"*64,
        "destiny.source.size_bytes": "100", "destiny.source.mtime_ns": "1",
        "destiny.source.row_count": "10", "destiny.generator.version": "1.0.0",
        "destiny.generator.git_commit": "d"*40, "destiny.generated_at_utc": NOW.isoformat(),
        "destiny.trade_count": "0", "destiny.trade_volume": "0",
    }
    tape = pa.Table.from_batches([], schema=TRADES_SCHEMA)
    pq.write_table(tape.replace_schema_metadata(metadata), path)
    with path.open("rb") as fh:
        fp = fingerprint_source(path, fh, data_root=tmp_path)
        with pq.ParquetFile(fh) as reader:
            lineage = tape_source_lineage(reader, fp, contract=contract, physical_date=DAY)
    assert lineage.mbo_row_count == 10
    assert lineage.trade_volume == 0
    assert lineage.dependency.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
    assert lineage.dependency.path == path.relative_to(tmp_path).as_posix()
    assert lineage.dependency.row_count == 0
    for key, value in (("destiny.source.path", "normalized/wrong.parquet"),
                       ("destiny.trade_count", "1"), ("destiny.schema_version", "2.0.0")):
        pq.write_table(tape.replace_schema_metadata(dict(metadata, **{key: value})), path)
        with path.open("rb") as fh:
            fp = fingerprint_source(path, fh, data_root=tmp_path)
            with pq.ParquetFile(fh) as reader:
                with pytest.raises(ValueError):
                    tape_source_lineage(reader, fp, contract=contract, physical_date=DAY)
