"""Discover supported datasets and existing partitions without loading rows."""
from __future__ import annotations

from pathlib import Path

from config import DATA_ROOT
from ingestion.market_config import MARKET_CONFIG
from .derived.intervals import IntervalLike, parse_interval
from .paths import DATASETS, Dataset, DateLike, RootLike, parse_date, partition_files, partition_path, product_config, product_dir, product_from_contract


def datasets() -> dict[str, str]:
    """Return implemented dataset names and descriptions.

    Returns
    -------
    dict[str, str]
        Registered dataset descriptions, not a claim of on-disk coverage.

    Examples
    --------
    >>> datasets()
    """
    return {name: spec.description for name, spec in DATASETS.items()}


def products() -> list[str]:
    """Return registered product tickers, including those without local data."""
    return sorted(MARKET_CONFIG)


def windows(product: str) -> list[str]:
    """Return allowed Research window names for a registered product.

    Examples
    --------
    >>> windows("NIY")
    ['asia', 'us']
    """
    return list(product_config(product)["research_windows"])


def contracts(product: str, *, dataset: Dataset = "mbo", date: DateLike | None = None,
              data_root: RootLike = None, interval: IntervalLike | None = None, depth: int | None = None) -> list[str]:
    """List contracts with at least one matching physical Parquet partition.

    Parameters
    ----------
    product : str
        Registered product ticker, for example "ES".
    dataset : {"mbo", "mbp1", "trades", "ohlcv", "mbpn"}, default "mbo"
        Dataset to discover.
    date : str or datetime.date, optional
        Restrict to a physical partition date.
    interval : str or int or BarInterval, optional
        Required for OHLCV; forbidden for other datasets. OHLCV dates are UTC.
    data_root : str or pathlib.Path, optional
        Override the configured data directory.

    Returns
    -------
    list[str]
        Sorted canonical contracts, including calendar spreads.

    Examples
    --------
    >>> contracts("ES", date="2025-10-01")
    """
    day = parse_date(date) if date is not None else None
    base = product_dir(dataset, product, data_root, interval=interval, depth=depth)
    found = []
    for directory in base.glob("contract=*"):
        contract = directory.name.removeprefix("contract=")
        if not directory.is_dir():
            continue
        if product_from_contract(contract) != product:
            raise ValueError(f"Contract/product path mismatch: {directory}")
        exists = (partition_path(dataset, contract, day, data_root, interval=interval, depth=depth).is_file() if day is not None
                  else bool(partition_files(dataset, contract, data_root, interval=interval, depth=depth)))
        if exists:
            found.append(contract)
    return sorted(found)


def dates(instrument: str, *, dataset: Dataset = "mbo", data_root: RootLike = None,
          interval: IntervalLike | None = None, depth: int | None = None) -> list[str]:
    """List physical partition dates for a product or explicit contract.

    Parameters
    ----------
    instrument : str
        Product ticker or canonical contract.
    dataset : {"mbo", "mbp1", "trades", "ohlcv", "mbpn"}, default "mbo"
        Dataset to discover.
    interval : str or int or BarInterval, optional
        Required for OHLCV; forbidden for other datasets. OHLCV dates are UTC.
    data_root : str or pathlib.Path, optional
        Override the configured data directory.

    Returns
    -------
    list[str]
        Sorted ISO dates. Missing days are not filled or inferred.

    Examples
    --------
    >>> dates("ESZ25")
    """
    from .paths import _layout_spec
    _layout_spec(dataset, interval, depth)
    symbols = contracts(instrument, dataset=dataset, data_root=data_root, interval=interval, depth=depth) if instrument in MARKET_CONFIG else [instrument]
    return sorted({day.isoformat() for c in symbols for day, _ in partition_files(dataset, c, data_root, interval=interval, depth=depth)})


def _materialized_intervals(data_root: RootLike = None) -> tuple[str, ...]:
    """Discover canonical interval directories for metadata-only overview."""
    root = Path(DATA_ROOT if data_root is None else data_root)
    base = root / DATASETS["ohlcv"].layer
    found = []
    for path in base.glob("interval=*"):
        if not path.is_dir() or path.is_symlink():
            continue
        name = path.name.removeprefix("interval=")
        try:
            interval = parse_interval(name)
        except (TypeError, ValueError):
            continue
        if name == interval.name:
            found.append(interval)
    return tuple(i.name for i in sorted(found, key=lambda i: i.ns))
