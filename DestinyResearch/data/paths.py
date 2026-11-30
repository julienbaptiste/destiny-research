"""Dataset registry and physical partition resolution.

A file date is a provider partition label, never an inferred trading date.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
import re
from types import MappingProxyType
from typing import Literal

from config import DATA_ROOT
from ingestion.market_config import MARKET_CONFIG

Dataset = Literal["mbo", "mbp1"]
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
    "mbp1": DatasetSpec("reconstructed", "mbp1", "Atomic top-of-book snapshots"),
})


def dataset_spec(dataset: str) -> DatasetSpec:
    try:
        return DATASETS[dataset]
    except KeyError as exc:
        raise ValueError(f"Unknown dataset {dataset!r}; use {list(DATASETS)}") from exc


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


def product_dir(dataset: str, product: str, data_root: RootLike = None) -> Path:
    spec = dataset_spec(dataset)
    cfg = product_config(product)
    root = Path(data_root) if data_root is not None else DATA_ROOT
    return (root / spec.layer / f"provider={cfg['provider']}" /
            f"venue={cfg['exchange']}" / f"product={product}")


def partition_path(dataset: str, contract: str, day: DateLike, data_root: RootLike = None) -> Path:
    """Build the exact physical partition path without reading data."""
    d = parse_date(day)
    spec = dataset_spec(dataset)
    return (product_dir(dataset, product_from_contract(contract), data_root) /
            f"contract={contract}" / f"year={d.year:04d}" / f"month={d.month:02d}" /
            f"{contract}_{d:%Y%m%d}_{spec.suffix}.parquet")


def partition_files(dataset: str, contract: str, data_root: RootLike = None) -> list[tuple[date, Path]]:
    """Enumerate canonical files for one contract, ordered by physical date."""
    spec = dataset_spec(dataset)
    base = product_dir(dataset, product_from_contract(contract), data_root) / f"contract={contract}"
    result = []
    for path in base.glob(f"year=*/month=*/{contract}_*_{spec.suffix}.parquet"):
        match = re.fullmatch(rf"{re.escape(contract)}_([0-9]{{8}})_{re.escape(spec.suffix)}\.parquet", path.name)
        if match and path.is_file():
            day = parse_date(match[1])
            if path != partition_path(dataset, contract, day, data_root):
                raise ValueError(f"Partition path/date mismatch: {path}")
            result.append((day, path))
    return sorted(result)
