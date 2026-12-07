"""Dataset registry and physical partition resolution.

MBO/MBP-1/Trades use provider file dates; OHLCV uses UTC bar dates.
Neither is an inferred exchange trading date.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path
import re
from types import MappingProxyType
from typing import Literal

from config import DATA_ROOT
from ingestion.market_config import MARKET_CONFIG
from .derived.intervals import IntervalLike, parse_interval

Dataset = Literal["mbo", "mbp1", "trades", "ohlcv", "mbpn"]
MBPN_DEPTHS = (1, 5, 10)


def check_mbpn_depth(depth: int) -> int:
    """Reject implicit depth, bools and unqualified depth values."""
    if type(depth) is not int or depth not in MBPN_DEPTHS:
        raise ValueError(f"Supported MBP-N depths: {MBPN_DEPTHS}")
    return depth
DateLike = str | date
RootLike = str | Path | None


@dataclass(frozen=True, slots=True)
class DatasetSpec:
    layer: str
    suffix: str
    description: str
    clock: str = "ts_recv"


DATASETS = MappingProxyType({
    "mbo": DatasetSpec("normalized", "mbo", "Canonical market-by-order events"),
    "mbpn": DatasetSpec("reconstructed", "mbpn", "Versioned atomic depth snapshots"),
    "mbp1": DatasetSpec("reconstructed", "mbp1", "Atomic top-of-book snapshots"),
    "trades": DatasetSpec("derived/trades", "trades", "Canonical trade prints"),
    "ohlcv": DatasetSpec("derived/ohlcv", "ohlcv", "Final event-time trade bars", "ts_start"),
})


def dataset_spec(dataset: str) -> DatasetSpec:
    try:
        return DATASETS[dataset]
    except KeyError as exc:
        raise ValueError(f"Unknown dataset {dataset!r}; use {list(DATASETS)}") from exc


def _layout_spec(dataset: str, interval: IntervalLike | None, depth: int | None = None) -> DatasetSpec:
    """Resolve the physical layout, including interval-specific OHLCV paths."""
    if dataset == "mbpn":
        if interval is not None:
            raise ValueError("interval is only supported for OHLCV")
        return _mbpn_spec(depth)
    if depth is not None:
        raise ValueError("depth is only supported for MBP-N")
    if dataset == "ohlcv":
        if interval is None:
            raise ValueError("OHLCV requires an explicit interval")
        canonical = parse_interval(interval).name
        spec = DATASETS["ohlcv"]
        return replace(spec, layer=f"{spec.layer}/interval={canonical}")
    if interval is not None:
        raise ValueError("interval is only supported for OHLCV")
    return dataset_spec(dataset)


def parse_date(value: DateLike) -> date:
    """Parse an explicit civil/partition date; do not accept datetimes."""
    if isinstance(value, datetime):
        raise TypeError("Pass a date, not a datetime")
    if isinstance(value, date):
        return value
    if isinstance(value, str) and re.fullmatch(r"[0-9]{8}|[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return date.fromisoformat(value if "-" in value else f"{value[:4]}-{value[4:6]}-{value[6:]}")
    raise ValueError(f"Invalid date {value!r}; use YYYY-MM-DD or YYYYMMDD")


def product_config(product: str) -> dict:
    try:
        return MARKET_CONFIG[product]
    except KeyError as exc:
        raise ValueError(f"Unknown product {product!r}") from exc


def product_from_contract(contract: str) -> str:
    """Resolve canonical outright or calendar-spread symbols, longest prefix first."""
    if not isinstance(contract, str):
        raise TypeError("Contract must be a canonical string")
    for product in sorted(MARKET_CONFIG, key=len, reverse=True):
        if contract.startswith(product):
            suffix = contract[len(product):]
            if re.fullmatch(r"(?:[FGHJKMNQUVXZ][0-9]{2}|_CAL_[FGHJKMNQUVXZ][0-9]{2}[FGHJKMNQUVXZ][0-9]{2})", suffix):
                return product
    raise ValueError(f"Unknown canonical contract {contract!r}; pass an explicit contract")


def _product_dir_for_spec(spec: DatasetSpec, product: str, data_root: RootLike) -> Path:
    """Resolve the physical identity for a registered dataset layout."""
    cfg = product_config(product)
    root = Path(data_root) if data_root is not None else DATA_ROOT
    return (root / spec.layer / f"provider={cfg['provider']}" /
            f"venue={cfg['exchange']}" / f"product={product}")


def product_dir(dataset: str, product: str, data_root: RootLike = None, *,
                interval: IntervalLike | None = None, depth: int | None = None) -> Path:
    return _product_dir_for_spec(_layout_spec(dataset, interval, depth), product, data_root)


def _partition_path_for_spec(spec: DatasetSpec, contract: str, day: date,
                             data_root: RootLike) -> Path:
    return (_product_dir_for_spec(spec, product_from_contract(contract), data_root) /
            f"contract={contract}" / f"year={day.year:04d}" / f"month={day.month:02d}" /
            f"{contract}_{day:%Y%m%d}_{spec.suffix}.parquet")


def partition_path(dataset: str, contract: str, day: DateLike, data_root: RootLike = None, *,
                   interval: IntervalLike | None = None, depth: int | None = None) -> Path:
    """Resolve a file path; OHLCV requires an interval and a UTC date."""
    d = parse_date(day)
    return _partition_path_for_spec(_layout_spec(dataset, interval, depth), contract, d, data_root)


def trades_partition_path(contract: str, day: DateLike, data_root: RootLike = None) -> Path:
    """Resolve a Trades Only destination using the public physical registry."""
    return partition_path("trades", contract, day, data_root)


def ohlcv_partition_path(contract: str, day: DateLike, interval: IntervalLike,
                         data_root: RootLike = None) -> Path:
    """Resolve an OHLCV destination using its canonical UTC-date layout."""
    return partition_path("ohlcv", contract, day, data_root, interval=interval)


def partition_files(dataset: str, contract: str, data_root: RootLike = None, *,
                    interval: IntervalLike | None = None, depth: int | None = None) -> list[tuple[date, Path]]:
    """Enumerate canonical files ordered by date, for one explicit interval if OHLCV."""
    spec = _layout_spec(dataset, interval, depth)
    base = _product_dir_for_spec(spec, product_from_contract(contract), data_root) / f"contract={contract}"
    result = []
    for path in base.glob(f"year=*/month=*/{contract}_*_{spec.suffix}.parquet"):
        match = re.fullmatch(rf"{re.escape(contract)}_([0-9]{{8}})_{re.escape(spec.suffix)}\.parquet", path.name)
        if match and path.is_file():
            day = parse_date(match[1])
            if path != _partition_path_for_spec(spec, contract, day, data_root):
                raise ValueError(f"Partition path/date mismatch: {path}")
            result.append((day, path))
    return sorted(result)


def _mbpn_spec(depth: int) -> DatasetSpec:
    """One explicit depth; never resolve through the legacy MBP-1 layout."""
    n = check_mbpn_depth(depth)
    return DatasetSpec(f"reconstructed/depth={n}", f"mbp{n}",
                       f"Versioned MBP-{n} snapshots")


def mbpn_product_dir(product: str, depth: int, data_root: RootLike = None) -> Path:
    return _product_dir_for_spec(_mbpn_spec(depth), product, data_root)


def mbpn_partition_path(contract: str, day: DateLike, depth: int,
                        data_root: RootLike = None) -> Path:
    """Resolve the depth-specific physical key; provider file date, not UTC bars."""
    return _partition_path_for_spec(_mbpn_spec(depth), contract, parse_date(day), data_root)
