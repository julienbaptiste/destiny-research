"""Discover supported datasets and existing partitions without loading rows."""
from __future__ import annotations

from ingestion.market_config import MARKET_CONFIG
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
              data_root: RootLike = None) -> list[str]:
    """List contracts with at least one matching physical Parquet partition.

    Parameters
    ----------
    product : str
        Registered product ticker, for example "ES".
    dataset : {"mbo", "mbp1", "trades"}, default "mbo"
        Dataset to discover.
    date : str or datetime.date, optional
        Restrict to a physical partition date.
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
    base = product_dir(dataset, product, data_root)
    found = []
    for directory in base.glob("contract=*"):
        contract = directory.name.removeprefix("contract=")
        if not directory.is_dir():
            continue
        if product_from_contract(contract) != product:
            raise ValueError(f"Contract/product path mismatch: {directory}")
        exists = (partition_path(dataset, contract, day, data_root).is_file() if day is not None
                  else bool(partition_files(dataset, contract, data_root)))
        if exists:
            found.append(contract)
    return sorted(found)


def dates(instrument: str, *, dataset: Dataset = "mbo", data_root: RootLike = None) -> list[str]:
    """List physical partition dates for a product or explicit contract.

    Parameters
    ----------
    instrument : str
        Product ticker or canonical contract.
    dataset : {"mbo", "mbp1", "trades"}, default "mbo"
        Dataset to discover.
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
    symbols = contracts(instrument, dataset=dataset, data_root=data_root) if instrument in MARKET_CONFIG else [instrument]
    return sorted({day.isoformat() for c in symbols for day, _ in partition_files(dataset, c, data_root)})
