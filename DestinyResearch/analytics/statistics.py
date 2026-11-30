"""Descriptive canonical MBO statistics; methodology audit remains R0.5A."""
from __future__ import annotations

import duckdb
import pyarrow as pa

from ingestion.research_windows import research_intervals
from ingestion.sessions import session_where_clause
from DestinyResearch.data.catalog import dates
from DestinyResearch.data.paths import DateLike, RootLike, parse_date, partition_path, product_config, product_from_contract


# Keep empty/all-null aggregate outputs type-stable across partitions.
_STATS_SCHEMA = pa.schema([
    ("contract", pa.string()), ("product", pa.string()), ("date", pa.string()),
    ("schema", pa.string()), ("session", pa.string()),
    *((name, pa.int64()) for name in (
        "n_rows", "n_add", "n_cancel", "n_modify", "n_trade", "n_fill", "n_clear",
        "price_min", "price_max",
    )),
    *((name, pa.float64()) for name in (
        "cancel_rate", "fill_rate", "order_to_trade_ratio", "price_min_pts", "price_max_pts",
    )),
    ("price_range_ticks", pa.int64()), ("tick_size_pts", pa.float64()),
])


def get_contract_stats(contract: str, date: DateLike, *, window: str | None = None,
                       data_root: RootLike = None) -> dict:
    """Aggregate canonical MBO action counts and trade price bounds.

    Parameters
    ----------
    contract : str
        Explicit contract, not an implicit front contract.
    date : str or datetime.date
        Physical partition date.
    window : str, optional
        Named Research window; None includes the whole file.
    data_root : str or pathlib.Path, optional
        Override data root.

    Returns
    -------
    dict
        Counts, price bounds and legacy descriptive ratios. Ratios are
        unqualified research metrics pending R0.5A; not fill probabilities.

    Notes
    -----
    MBP snapshots cannot substitute for canonical trade counts.
    """
    day = parse_date(date)
    product = product_from_contract(contract)
    path = partition_path("mbo", contract, day, data_root)
    if not path.is_file():
        raise FileNotFoundError(path)
    predicate = session_where_clause(research_intervals(product, day, window)) if window is not None else "TRUE"
    sql = f"""
        SELECT COUNT(*) AS n_rows,
               COUNT(*) FILTER (WHERE action = 'ADD') AS n_add,
               COUNT(*) FILTER (WHERE action = 'CANCEL') AS n_cancel,
               COUNT(*) FILTER (WHERE action = 'MODIFY') AS n_modify,
               COUNT(*) FILTER (WHERE action = 'TRADE') AS n_trade,
               COUNT(*) FILTER (WHERE action = 'FILL') AS n_fill,
               COUNT(*) FILTER (WHERE action = 'CLEAR') AS n_clear,
               MIN(price) FILTER (WHERE action = 'TRADE') AS price_min,
               MAX(price) FILTER (WHERE action = 'TRADE') AS price_max
        FROM read_parquet(?, hive_partitioning=false) WHERE {predicate}
    """
    with duckdb.connect(config={"memory_limit": "2GB", "threads": 2}) as con:
        result = con.execute(sql, [str(path)])
        values = dict(zip([c[0] for c in result.description], result.fetchone()))
    tick = product_config(product)["tick_size_fp"]
    n_add, n_modify, n_cancel, n_fill = (values[k] for k in ("n_add", "n_modify", "n_cancel", "n_fill"))
    denominator = n_add + n_modify
    pmin, pmax = values["price_min"], values["price_max"]
    return {
        "contract": contract, "product": product, "date": day.isoformat(),
        "schema": "mbo", "session": window or "full", **values,
        "cancel_rate": round((n_cancel - n_fill) / denominator, 4) if denominator else None,
        "fill_rate": round(n_fill / denominator, 4) if denominator else None,
        "order_to_trade_ratio": round(denominator / n_fill, 2) if n_fill else None,
        "price_min_pts": pmin / 1e9 if pmin is not None else None,
        "price_max_pts": pmax / 1e9 if pmax is not None else None,
        "price_range_ticks": (pmax - pmin) // tick if pmin is not None and pmax is not None else None,
        "tick_size_pts": tick / 1e9,
    }


def get_product_stats(contract: str, start: DateLike, end: DateLike, *,
                      window: str | None = None, data_root: RootLike = None) -> pa.Table:
    """Return per-partition descriptive statistics for an explicit contract.

    Parameters
    ----------
    contract : str
        Explicit contract for the whole range; no roll selection.
    start, end : str or datetime.date
        Inclusive physical partition range.
    window : str, optional
        Named Research window.
    data_root : str or pathlib.Path, optional
        Override data root.

    Returns
    -------
    pyarrow.Table
        One row per available partition, including zero-trade days.
    """
    product_from_contract(contract)
    lo, hi = parse_date(start), parse_date(end)
    if lo > hi:
        raise ValueError("start must be <= end")
    rows = [get_contract_stats(contract, d, window=window, data_root=data_root)
            for d in dates(contract, data_root=data_root) if lo <= parse_date(d) <= hi]
    return pa.Table.from_pylist(rows, schema=_STATS_SCHEMA)


def get_cross_market_summary(contracts: list[str], date: DateLike, *,
                             data_root: RootLike = None) -> pa.Table:
    """Return MBO descriptive statistics for explicit contracts on one file date.

    Parameters
    ----------
    contracts : list[str]
        Explicit contract symbols.
    date : str or datetime.date
        Physical partition date.
    data_root : str or pathlib.Path, optional
        Override data root.

    Returns
    -------
    pyarrow.Table
        One row per contract. Missing files raise rather than silently skip.
    """
    return pa.Table.from_pylist([get_contract_stats(c, date, data_root=data_root) for c in contracts],
                               schema=_STATS_SCHEMA)
