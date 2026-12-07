"""Notebook-oriented discovery, metadata and quick reference."""
from __future__ import annotations

from typing import TYPE_CHECKING
import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.catalog import contracts, dates, datasets, products, windows, _materialized_intervals
from DestinyResearch.data.derived.intervals import IntervalLike
from DestinyResearch.data.paths import Dataset, DateLike, RootLike, _layout_spec, partition_files, partition_path, product_config

if TYPE_CHECKING:
    import pandas as pd


def schema(dataset: Dataset, contract: str | None = None, date: DateLike | None = None,
           *, data_root: RootLike = None, interval: IntervalLike | None = None, depth: int | None = None) -> pa.Schema:
    """Read an actual Parquet footer without loading event rows.

    Parameters
    ----------
    dataset : {"mbo", "mbp1", "trades", "ohlcv", "mbpn"}
        Data product.
    contract : str, optional
        Limit the sample to an explicit contract.
    date : str or datetime.date, optional
        Exact partition date (UTC for OHLCV); requires contract.
    interval : str or int or BarInterval, optional
        Required for OHLCV, forbidden otherwise.
    data_root : str or pathlib.Path, optional
        Override data root.

    Returns
    -------
    pyarrow.Schema
        Actual file schema; without contract/date, inspect the first
        available file deterministically. This is not a schema release gate.

    Examples
    --------
    >>> schema("mbo")
    >>> schema("mbp1", "ESZ25", "2025-10-01")
    """
    _layout_spec(dataset, interval, depth)
    if date is not None:
        if contract is None:
            raise ValueError("date requires contract")
        return pq.read_schema(partition_path(dataset, contract, date, data_root, interval=interval, depth=depth))
    symbols = (contract,) if contract is not None else (
        c for p in products() for c in contracts(p, dataset=dataset, data_root=data_root, interval=interval, depth=depth))
    for symbol in symbols:
        paths = partition_files(dataset, symbol, data_root, interval=interval, depth=depth)
        if paths:
            return pq.read_schema(paths[0][1])
    raise FileNotFoundError(f"No local files for {dataset}")


def partition_lineage(dataset: Dataset, contract: str, date: DateLike,
                      *, data_root: RootLike = None, interval: IntervalLike | None = None, depth: int | None = None) -> dict[str, str]:
    """Read Destiny-namespaced footer metadata for one physical partition.

    OHLCV requires interval and uses a UTC date.
    This is metadata inspection, not proof of freshness or content integrity.
    Returns decoded UTF-8 keys/values exactly as stored, without the internal
    ARROW:schema entry. An older file without Destiny metadata returns {}.
    Missing or unreadable files and malformed UTF-8 raise explicitly.
    """
    path = partition_path(dataset, contract, date, data_root, interval=interval, depth=depth)
    metadata = pq.read_metadata(path).metadata or {}
    return {key.decode("utf-8"): value.decode("utf-8")
            for key, value in metadata.items() if key.startswith(b"destiny.")}


def get_info(product: str, *, data_root: RootLike = None) -> dict:
    """Return a copy of instrument metadata and local MBO coverage."""
    from copy import deepcopy
    cfg = deepcopy(product_config(product))
    cfg["ticker"] = product
    cfg["tick_size_pts"] = cfg["tick_size_fp"] / 1e9
    cfg["price_floor_pts"] = cfg["price_floor_fp"] / 1e9
    cfg["available_dates"] = dates(product, data_root=data_root)
    cfg["contracts"] = contracts(product, data_root=data_root)
    return cfg


def show_info(product: str, *, data_root: RootLike = None) -> None:
    """Print instrument specifications, profiles and local MBO coverage."""
    info = get_info(product, data_root=data_root)
    print(f"{product} — {info['exchange']} / {info['provider']}")
    print(f"Tick: {info['tick_size_pts']} | Point value: {info['point_value']} {info['currency']}")
    print(f"Session profile: {info['session_profile']} | Research windows: {windows(product)}")
    print(f"Contracts: {info['contracts']} | Partitions: {len(info['available_dates'])}")


def overview(*, data_root: RootLike = None) -> None:
    """Print local partition coverage for each implemented dataset/product."""
    for dataset in datasets():
        if dataset == "mbpn":
            from DestinyResearch.data.paths import MBPN_DEPTHS
            for depth in MBPN_DEPTHS:
                print(f"\\nmbpn (depth={depth})")
                for product in products():
                    available = dates(product, dataset=dataset, data_root=data_root, depth=depth)
                    span = f"{available[0]} — {available[-1]}" if available else "not materialized"
                    print(f"  {product:6s} {len(available):4d} dates  {span}")
            continue
        depth = None
        intervals = _materialized_intervals(data_root) if dataset == "ohlcv" else (None,)
        if not intervals:
            print("\nohlcv — no materialized intervals")
        for interval in intervals:
            print(f"\n{dataset}" if interval is None else f"\n{dataset} ({interval}, UTC)")
            for product in products():
                available = dates(product, dataset=dataset, data_root=data_root, interval=interval, depth=depth)
                span = f"{available[0]} — {available[-1]}" if available else "no data"
                print(f"  {product:6s} {len(available):4d} dates  {span}")


def help() -> None:
    """Print a quick API reference for notebook users."""
    print("""DestinyResearch quick reference
  datasets()                     Implemented dataset names
  products()                     Registered instruments
  contracts("ES")                Available canonical contracts
  dates("ESZ25")                 Physical partition dates
  windows("NIY")                 Research observation windows
  schema("mbo")                  Inspect a local Parquet footer
  partition_lineage("trades", "ESZ25", "2025-10-01")
  plan_trades(products=["ES"], mode="missing")  Read-only generation plan
  execute_trades_plan(plan, confirm_plan_id=plan.plan_id)  Explicit execution
  plan_ohlcv(products=["ES"], intervals=["1s", "1m", "1d"])
  execute_ohlcv_plan(plan, confirm_plan_id=plan.plan_id)
  read("ohlcv", "ESZ25", date="2025-10-01", interval="1m")
  partition_lineage("ohlcv", "ESZ25", "2025-10-01", interval="1m")
  plan_mbpn(contracts=["ESZ25"], date="2025-10-01", depths=[5, 10])
  execute_mbpn_plan(plan, confirm_plan_id=plan.plan_id)
  read("mbpn", "ESZ25", date="2025-10-01", depth=5)
  partition_lineage("mbpn", "ESZ25", "2025-10-01", depth=5)
  read("trades", "ESZ25", date="2025-10-01")
  read("mbo", "ESZ25", date="2025-10-01")
  scan("mbo", "ESZ25", start="2025-10-01", end="2025-10-03")
  get_contract_stats("ESZ25", "2025-10-01", window="us")
  get_product_stats("ESZ25", "2025-10-01", "2025-10-03")
  get_cross_market_summary(["ESZ25"], "2025-10-01")
  filter_window(table, "ES", "2025-10-01", "us")
  get_info("ES") / show_info("ES") / overview()
  futures_month_codes()
  with_datetime(table) / to_df(table)
  get_front_contract("NIY", "2025-06-16", window="asia")
  get_roll_schedule("NIY", "2025-06-16", "2025-06-20", window="asia")
  get_contract_liquidity("NIY", "2025-06-16", window="asia")
  Roll functions use scheduled trading dates, prior-window information and
  metric="volume" (default) or "n_trades"; reference="exchange" is optional.
Use Python's help(dr.read) or dr.read? in Jupyter for the full signature.
Dates are physical partition labels (UTC bar dates for OHLCV). OHLCV is final
event-time data, not a causal release schedule. Time/window filters keep whole bars.
""")


def to_df(table: pa.Table) -> pd.DataFrame:
    """Explicitly materialize an Arrow table as pandas; may increase RAM."""
    return table.to_pandas()
