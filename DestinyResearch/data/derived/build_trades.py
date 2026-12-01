"""Single-partition MBO -> Trades Only generator.

RD.5.A.1 establishes the interface and path resolution only. Extraction,
lineage and failure-atomic publication must be implemented and qualified
before this function can generate any files.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date as Date
from pathlib import Path
from typing import Mapping

from DestinyResearch.data.paths import (
    DateLike, RootLike, parse_date, partition_path, trades_partition_path,
)


DEFAULT_BATCH_SIZE = 100_000
DEFAULT_COMPRESSION = "zstd"


@dataclass(frozen=True, slots=True)
class TradesBuildResult:
    """Metadata for a successfully validated and published partition.

    Counts and byte sizes are exact Python integers. Quality counters describe
    the retained canonical prints; peak RSS, when available, is process-level.
    No successful result is returned until publication completes.
    """

    contract: str
    partition_date: Date
    source_path: Path
    destination_path: Path
    source_row_count: int
    trade_count: int
    trade_volume: int
    source_sha256: str
    source_size_bytes: int
    source_mtime_ns: int
    output_size_bytes: int
    quality_counters: Mapping[str, int]
    elapsed_seconds: float
    peak_rss_bytes: int | None


def build_trades_partition(
    contract: str,
    date: DateLike,
    *,
    data_root: RootLike = None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    compression: str = DEFAULT_COMPRESSION,
    overwrite: bool = False,
) -> TradesBuildResult:
    """Build one physical partition (interface reserved in RD.5.A.1).

    A complete implementation must reject missing/invalid sources, protect
    existing outputs unless overwrite is explicitly enabled, and validate a
    staged file before publication. This entry point is not exposed via dr.
    It currently fails closed without reading or writing any dataset.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if not isinstance(compression, str) or not compression.strip():
        raise ValueError("compression must be a nonempty codec name")
    if type(overwrite) is not bool:
        raise TypeError("overwrite must be a bool")

    day = parse_date(date)
    # Reuse the canonical path resolver; this step performs no filesystem I/O.
    partition_path("mbo", contract, day, data_root)
    trades_partition_path(contract, day, data_root)

    raise NotImplementedError(
        "RD.5.A.1 defines the generator interface only; extraction and "
        "validated publication are pending RD.5.A.2-A.4"
    )
