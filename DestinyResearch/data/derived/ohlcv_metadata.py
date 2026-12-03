"""OHLCV V1 multi-source footer lineage (RD.3.A.3).

Footer validation proves structural and accounting consistency, not source
coverage, source freshness or row-level equivalence. Hash physical source
bytes via common.lineage on the same descriptor used for Parquet reading.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import Final, Iterable, Mapping

import pyarrow.parquet as pq

from DestinyResearch.data.common.lineage import GeneratorIdentity, SourceFingerprint
from DestinyResearch.data.paths import DateLike, parse_date, partition_path, product_config, product_from_contract
from .freshness import COMPATIBLE_VERSIONS as COMPATIBLE_TRADES_VERSIONS
from .freshness import _parse_metadata as _parse_trades_metadata
from .intervals import IntervalLike, parse_interval
from .ohlcv_aggregation import AggregationStatistics, CountVolume, EXCLUSION_REASONS
from .schemas import OHLCV_CONTRACT_VERSION, OHLCV_SCHEMA, OHLCV_SCHEMA_VERSION, TRADES_SCHEMA


OHLCV_GENERATOR_VERSION: Final[str] = "1.0.1"
COMPATIBLE_OHLCV_VERSIONS = frozenset({
    (OHLCV_SCHEMA_VERSION, OHLCV_CONTRACT_VERSION, OHLCV_GENERATOR_VERSION),
})
_UINT64_MAX = 2**64 - 1
_MAX_SIZE = 2**32 - 1
_NS_PER_DAY = 86_400_000_000_000
_EPOCH = date(1970, 1, 1)
_POPULATIONS = ("scanned", "target", "eligible", "excluded", "late")
_BASE_KEYS = frozenset("destiny." + key for key in (
    "dataset", "schema_version", "contract_version", "generator.version",
    "generator.git_commit", "generated_at_utc", "interval_ns", "utc_date",
    "provider", "venue", "product", "contract", "source.dataset",
    "source.count", "source.dependencies", "source.dependencies_sha256",
    "source.revisions_sha256",
    "bar_count", "n_unreliable_ts_recv",
))
_COUNTER_KEYS = frozenset(
    f"destiny.{name}.{metric}"
    for name in (*_POPULATIONS, *(f"excluded.{r}" for r in EXCLUSION_REASONS))
    for metric in ("count", "volume")
)
REQUIRED_OHLCV_METADATA = _BASE_KEYS | _COUNTER_KEYS


class IncompatibleVersionError(ValueError):
    """The declared version tuple is not approved for V1 consumption."""


def _nonnegative(value: int, name: str, *, uint64: bool = False) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"Invalid nonnegative integer: {name}")
    if uint64 and value > _UINT64_MAX:
        raise OverflowError(f"{name} exceeds uint64")
    return value


def _decimal(text: str, name: str) -> int:
    if not isinstance(text, str) or not re.fullmatch(r"0|[1-9][0-9]*", text):
        raise ValueError(f"Invalid canonical decimal metadata: {name}")
    return int(text)


def _sha256(text: str) -> str:
    if not isinstance(text, str) or not re.fullmatch(r"[0-9a-f]{64}", text):
        raise ValueError("Malformed source/dependency SHA-256")
    return text


def _relative(dataset: str, contract: str, day: DateLike) -> str:
    # Resolve using the existing canonical registry, never a caller's CWD or
    # machine-specific DATA_ROOT. This also rejects unknown contract symbols.
    return partition_path(dataset, contract, day, Path(".")).as_posix()


def _identity(contract: str) -> tuple[str, str, str]:
    product = product_from_contract(contract)
    cfg = product_config(product)
    return cfg["provider"], cfg["exchange"], product


def _utc_date(value: DateLike) -> date:
    day = parse_date(value)
    start = (day - _EPOCH).days * _NS_PER_DAY
    if not 0 <= start < start + _NS_PER_DAY <= _UINT64_MAX:
        raise ValueError("UTC date cannot represent a complete uint64 day")
    return day


@dataclass(frozen=True, slots=True)
class TapeDependency:
    """Portable identity of a physical Trades Only revision.

    Paths and mtime refer to the tape, not to its upstream MBO source.
    The manifest digest covers the complete record; revision identity excludes mtime.
    """

    provider: str
    venue: str
    product: str
    contract: str
    physical_date: str
    path: str
    sha256: str
    size_bytes: int
    mtime_ns: int
    row_count: int
    schema_version: str
    contract_version: str
    generator_version: str

    @property
    def key(self) -> tuple[str, str, str, str, str]:
        return self.provider, self.venue, self.product, self.contract, self.physical_date

    @property
    def versions(self) -> tuple[str, str, str]:
        return self.schema_version, self.contract_version, self.generator_version

    def __post_init__(self) -> None:
        if (self.provider, self.venue, self.product) != _identity(self.contract):
            raise ValueError("Noncanonical tape dependency identity")
        if not isinstance(self.physical_date, str) or (
            parse_date(self.physical_date).isoformat() != self.physical_date
        ):
            raise ValueError("Expected canonical ISO physical date")
        if self.path != _relative("trades", self.contract, self.physical_date):
            raise ValueError("Tape dependency path differs from canonical physical key")
        _sha256(self.sha256)
        if not _nonnegative(self.size_bytes, "tape size", uint64=True):
            raise ValueError("Tape file cannot have zero bytes")
        _nonnegative(self.row_count, "tape row count", uint64=True)
        if type(self.mtime_ns) is not int:
            raise ValueError("Tape mtime must be integer nanoseconds")
        for version in self.versions:
            if not isinstance(version, str) or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
                raise ValueError("Malformed tape version")
        if self.versions not in COMPATIBLE_TRADES_VERSIONS:
            raise IncompatibleVersionError("Unapproved Trades Only version tuple")


@dataclass(frozen=True, slots=True)
class TapeSourceLineage:
    dependency: TapeDependency
    mbo_row_count: int
    trade_volume: int


def tape_source_lineage(
    reader: pq.ParquetFile, fingerprint: SourceFingerprint, *,
    contract: str, physical_date: DateLike,
) -> TapeSourceLineage:
    """Bind a verified open tape fingerprint to its validated footer.

    The caller owns the descriptor and must hash/check it using the shared
    lineage helpers. This function neither hashes again nor opens MBO.
    A valid tape footer does not prove transitive freshness against MBO.
    """
    day = parse_date(physical_date)
    if not reader.schema_arrow.equals(TRADES_SCHEMA, check_metadata=False):
        raise ValueError("Source schema does not match Trades Only V1")
    # Reuse the existing tape footer parser, including Arrow-schema presence,
    # MBO lineage path, version syntax and recorded trade count checks.
    metadata, count, volume = _parse_trades_metadata(
        reader.metadata, _relative("mbo", contract, day))
    provider, venue, product = _identity(contract)
    dependency = TapeDependency(
        provider=provider, venue=venue, product=product, contract=contract,
        physical_date=day.isoformat(), path=fingerprint.relative_path,
        sha256=fingerprint.sha256, size_bytes=fingerprint.stat.size_bytes,
        mtime_ns=fingerprint.stat.mtime_ns, row_count=count,
        schema_version=metadata["destiny.schema_version"],
        contract_version=metadata["destiny.contract_version"],
        generator_version=metadata["destiny.generator.version"],
    )
    return TapeSourceLineage(dependency, int(metadata["destiny.source.row_count"]), volume)


@dataclass(frozen=True, slots=True)
class DependencyManifest:
    dependencies: tuple[TapeDependency, ...]
    canonical_json: str
    sha256: str
    revisions_sha256: str


def dependency_manifest(
    contract: str, dependencies: Iterable[TapeDependency],
) -> DependencyManifest:
    """Sort by full physical key and hash the exact canonical UTF-8 JSON."""
    _identity(contract)
    records = tuple(dependencies)
    if not records:
        raise ValueError("At least one explicit tape dependency is required")
    if any(not isinstance(item, TapeDependency) for item in records):
        raise TypeError("Expected TapeDependency records")
    if any(item.contract != contract for item in records):
        raise ValueError("Cannot mix contracts in OHLCV dependencies")
    ordered = tuple(sorted(records, key=lambda item: item.key))
    if len({item.key for item in ordered}) != len(ordered):
        raise ValueError("Duplicate physical tape dependency")
    serialized = json.dumps([asdict(item) for item in ordered], sort_keys=True,
                            separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    digest = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    # Preserve the complete manifest integrity hash while giving freshness a
    # separate content identity unaffected by filesystem-only timestamp changes.
    revisions = [{k: v for k, v in asdict(item).items() if k != "mtime_ns"}
                 for item in ordered]
    revision_json = json.dumps(revisions, sort_keys=True, separators=(",", ":"),
                               ensure_ascii=False, allow_nan=False)
    return DependencyManifest(ordered, serialized, digest,
                              hashlib.sha256(revision_json.encode("utf-8")).hexdigest())


def _validate_pair(value: CountVolume, name: str) -> None:
    _nonnegative(value.count, f"{name}.count")
    _nonnegative(value.volume, f"{name}.volume")
    if value.volume > value.count * _MAX_SIZE:
        raise ValueError(f"Impossible count/volume pair: {name}")


def _validate_stats(
    stats: AggregationStatistics, manifest: DependencyManifest, *,
    bar_count: int, interval_ns: int, provider: str,
) -> None:
    """Reconcile exact population counters, including exclusion union bounds."""
    _nonnegative(bar_count, "bar_count", uint64=True)
    _nonnegative(stats.source_count, "source.count", uint64=True)
    if stats.source_count != len(manifest.dependencies):
        raise ValueError("Dependency count differs from aggregation statistics")
    for name in _POPULATIONS:
        _validate_pair(getattr(stats, name), name)
    reasons = dict(stats.by_reason)
    if len(stats.by_reason) != len(EXCLUSION_REASONS) or set(reasons) != set(EXCLUSION_REASONS):
        raise ValueError("Missing or duplicate exclusion reason")
    for name, pair in reasons.items():
        _validate_pair(pair, name)
    if reasons["zero_size"].volume != 0:
        raise ValueError("Zero-size exclusions cannot carry volume")

    if stats.scanned.count != sum(d.row_count for d in manifest.dependencies):
        raise ValueError("Scanned count differs from dependency footer row counts")
    if (stats.target.count > stats.scanned.count or stats.target.volume > stats.scanned.volume
            or stats.scanned.volume - stats.target.volume >
            (stats.scanned.count - stats.target.count) * _MAX_SIZE
            or stats.target != stats.eligible + stats.excluded):
        raise ValueError("Population reconciliation failed")
    # Reason totals overlap; each is a subset of the exclusion union and
    # their sum must cover the union, but equality is not required.
    for metric in ("count", "volume"):
        totals = [getattr(pair, metric) for pair in reasons.values()]
        union = getattr(stats.excluded, metric)
        if not max(totals) <= union <= sum(totals):
            raise ValueError("Exclusion reason/union reconciliation failed")
    if stats.eligible.count > stats.eligible.volume or stats.late.count > stats.late.volume:
        raise ValueError("Eligible/late prints require positive quantities")
    unreliable = _nonnegative(stats.n_unreliable_ts_recv, "n_unreliable_ts_recv")
    if (stats.late.count + unreliable > stats.eligible.count
            or stats.late.volume > stats.eligible.volume
            or stats.eligible.volume - stats.late.volume <
            stats.eligible.count - stats.late.count):
        raise ValueError("Late and unreliable diagnostics do not reconcile")
    if provider != "databento" and (
        unreliable != stats.eligible.count or stats.late != CountVolume()
    ):
        raise ValueError("Unqualified provider cannot report capture lateness")
    if (bool(bar_count) != bool(stats.eligible.count)
            or bar_count > min(_NS_PER_DAY // interval_ns, stats.eligible.count)
            or stats.eligible.volume > bar_count * _UINT64_MAX
            or stats.eligible.count > bar_count * _UINT64_MAX):
        raise ValueError("Bar count cannot reconcile with eligible population")


@dataclass(frozen=True, slots=True)
class OHLCVFooter:
    contract: str
    utc_date: date
    interval_ns: int
    generator: GeneratorIdentity
    generated_at_utc: datetime
    manifest: DependencyManifest
    stats: AggregationStatistics
    bar_count: int


def ohlcv_footer_metadata(
    *, contract: str, utc_date: DateLike, interval: IntervalLike,
    dependencies: Iterable[TapeDependency], generator: GeneratorIdentity,
    stats: AggregationStatistics, bar_count: int, generated_at_utc: datetime,
) -> dict[str, str]:
    """Encode the complete V1 destiny.* metadata using exact decimal strings."""
    provider, venue, product = _identity(contract)
    day = _utc_date(utc_date)
    interval_ns = parse_interval(interval).ns
    if (OHLCV_SCHEMA_VERSION, OHLCV_CONTRACT_VERSION, generator.version) not in COMPATIBLE_OHLCV_VERSIONS:
        raise IncompatibleVersionError("Unapproved OHLCV generator version")
    if not isinstance(generated_at_utc, datetime) or generated_at_utc.utcoffset() != timedelta(0):
        raise ValueError("Generation timestamp must be explicitly UTC")
    manifest = dependency_manifest(contract, dependencies)
    _validate_stats(stats, manifest, bar_count=bar_count,
                    interval_ns=interval_ns, provider=provider)
    result = {
        "destiny.dataset": "ohlcv",
        "destiny.schema_version": OHLCV_SCHEMA_VERSION,
        "destiny.contract_version": OHLCV_CONTRACT_VERSION,
        "destiny.generator.version": generator.version,
        "destiny.generator.git_commit": generator.git_commit,
        "destiny.generated_at_utc": generated_at_utc.astimezone(timezone.utc).isoformat(),
        "destiny.interval_ns": str(interval_ns),
        "destiny.utc_date": day.isoformat(),
        "destiny.provider": provider,
        "destiny.venue": venue,
        "destiny.product": product,
        "destiny.contract": contract,
        "destiny.source.dataset": "trades",
        "destiny.source.count": str(stats.source_count),
        "destiny.source.dependencies": manifest.canonical_json,
        "destiny.source.dependencies_sha256": manifest.sha256,
        "destiny.source.revisions_sha256": manifest.revisions_sha256,
        "destiny.bar_count": str(bar_count),
        "destiny.n_unreliable_ts_recv": str(stats.n_unreliable_ts_recv),
    }
    for name, pair in [
        *((name, getattr(stats, name)) for name in _POPULATIONS),
        *((f"excluded.{name}", pair) for name, pair in stats.by_reason),
    ]:
        result[f"destiny.{name}.count"] = str(pair.count)
        result[f"destiny.{name}.volume"] = str(pair.volume)
    return result


def parse_ohlcv_metadata(
    metadata: Mapping[str, str], *, contract: str,
    utc_date: DateLike, interval: IntervalLike,
) -> OHLCVFooter:
    """Validate metadata against an externally requested canonical key.

    Only pass the destiny.* namespace. Reject noncanonical JSON even if a
    recomputed hash matches it, including reordered records/duplicate keys.
    """
    if set(metadata) != REQUIRED_OHLCV_METADATA or any(
        not isinstance(value, str) for value in metadata.values()
    ):
        raise ValueError("Missing or unexpected OHLCV lineage metadata")
    m = metadata
    provider, venue, product = _identity(contract)
    day = _utc_date(utc_date)
    width = parse_interval(interval).ns
    if (m["destiny.dataset"], m["destiny.source.dataset"]) != ("ohlcv", "trades"):
        raise ValueError("Invalid OHLCV dataset identity")
    if (m["destiny.provider"], m["destiny.venue"], m["destiny.product"],
            m["destiny.contract"], m["destiny.utc_date"], m["destiny.interval_ns"]) != (
            provider, venue, product, contract, day.isoformat(), str(width)):
        raise ValueError("OHLCV metadata differs from requested physical key")
    versions = tuple(m["destiny." + name] for name in (
        "schema_version", "contract_version", "generator.version"))
    for version in versions:
        if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
            raise ValueError("Malformed OHLCV version")
    if versions not in COMPATIBLE_OHLCV_VERSIONS:
        raise IncompatibleVersionError("Unapproved OHLCV version tuple")
    generator = GeneratorIdentity(versions[2], m["destiny.generator.git_commit"])
    timestamp = datetime.fromisoformat(m["destiny.generated_at_utc"])
    if timestamp.utcoffset() != timedelta(0):
        raise ValueError("Generation timestamp must be explicitly UTC")

    encoded = m["destiny.source.dependencies"]
    records = json.loads(encoded)
    if not isinstance(records, list) or not all(isinstance(item, dict) for item in records):
        raise ValueError("Dependency JSON must be a list of objects")
    try:
        manifest = dependency_manifest(contract, (TapeDependency(**item) for item in records))
    except TypeError as exc:
        raise ValueError("Malformed dependency record") from exc
    if encoded != manifest.canonical_json:
        raise ValueError("Dependency JSON is not canonical")
    if _sha256(m["destiny.source.dependencies_sha256"]) != manifest.sha256:
        raise ValueError("Dependency SHA-256 mismatch")
    if _sha256(m["destiny.source.revisions_sha256"]) != manifest.revisions_sha256:
        raise ValueError("Dependency revision SHA-256 mismatch")

    def number(name: str) -> int:
        return _decimal(m["destiny." + name], name)

    def pair(name: str) -> CountVolume:
        return CountVolume(number(name + ".count"), number(name + ".volume"))

    stats = AggregationStatistics(
        scanned=pair("scanned"), target=pair("target"), eligible=pair("eligible"),
        excluded=pair("excluded"),
        by_reason=tuple((name, pair("excluded." + name)) for name in EXCLUSION_REASONS),
        late=pair("late"), n_unreliable_ts_recv=number("n_unreliable_ts_recv"),
        source_count=number("source.count"))
    bar_count = number("bar_count")
    _validate_stats(stats, manifest, bar_count=bar_count,
                    interval_ns=width, provider=provider)
    return OHLCVFooter(contract, day, width, generator, timestamp, manifest, stats, bar_count)


def read_ohlcv_footer(
    metadata: pq.FileMetaData, *, contract: str, utc_date: DateLike,
    interval: IntervalLike,
) -> OHLCVFooter:
    """Check physical Arrow schema, metadata namespace and actual row count.

    Does not read data pages or establish freshness. Full staged validation
    and dependency rechecks must precede publication.
    """
    raw = metadata.metadata or {}
    if b"ARROW:schema" not in raw or not metadata.schema.to_arrow_schema().equals(
        OHLCV_SCHEMA, check_metadata=False
    ):
        raise ValueError("Invalid OHLCV physical Arrow schema")
    decoded = {key.decode("utf-8"): value.decode("utf-8")
               for key, value in raw.items() if key.startswith(b"destiny.")}
    footer = parse_ohlcv_metadata(decoded, contract=contract, utc_date=utc_date, interval=interval)
    if footer.bar_count != metadata.num_rows:
        raise ValueError("OHLCV footer row count differs from recorded bar count")
    return footer
