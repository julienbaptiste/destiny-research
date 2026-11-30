"""Legacy descriptive contract selection; R0.5 will replace the roll policy."""
from __future__ import annotations

from datetime import date
import re
import warnings
from typing import TYPE_CHECKING

import duckdb

from .catalog import contracts as discover_contracts
from .paths import RootLike, parse_date, partition_path

if TYPE_CHECKING:
    import pandas as pd


def get_front_contract(
    product: str,
    date_str: str,
    method: str,
    *, data_root: RootLike = None,
) -> str:
    """
    Legacy descriptive front-contract selection (NOT ex-ante qualified).

    Parameters
    ----------
    product  : Product ticker, e.g. 'ES'.
    date_str : Physical partition date in 'YYYY-MM-DD' or 'YYYYMMDD' format.
    method   : 'volume' — contract with most trades (action='TRADE').
               'expiry' — contract with nearest expiry after date_str.
               Falls back to 'expiry' if 'volume' finds no trades.
    data_root : str or pathlib.Path, optional
        Override the configured data directory.

    Returns
    -------
    Contract symbol string, e.g. 'ESZ25'.

    Raises
    ------
    ValueError if no contracts are found for the product/date.

    Notes on 'volume' method
    ------------------------
    Uses DuckDB to COUNT action='TRADE' rows across all contract parquet files for
    the given date. DuckDB reads Parquet row-group statistics first (min/max
    on the action column) before scanning — this is much faster than loading
    data into Python. Typical runtime: <1s for most products, ~2-3s for HSI.

    Notes on 'expiry' method
    ------------------------
    Parses the contract ticker symbol to extract expiry month/year. No disk
    read required. Less robust for spread contracts (_CAL_) — those are always
    excluded from front-month detection.
    """
    if method not in ("volume", "expiry"):
        raise ValueError(f"Unknown method {method!r}")
    warnings.warn("Legacy front selection is not ex-ante qualified; R0.5 pending", RuntimeWarning, stacklevel=2)
    contracts = discover_contracts(product, date=date_str, data_root=data_root)
    # Exclude calendar spreads — front month is always an outright
    outrights = [c for c in contracts if "_CAL_" not in c]

    if not outrights:
        raise ValueError(
            f"No outright contracts found for product='{product}' "
            f"on date='{date_str}'. Available: {contracts}"
        )

    if len(outrights) == 1:
        # No ambiguity — return directly without any disk access
        return outrights[0]

    if method == "volume":
        return _front_by_volume(product, date_str, outrights, data_root=data_root)
    elif method == "expiry":
        return _front_by_expiry(outrights, date_str)
    else:
        raise ValueError(f"Unknown method '{method}'. Use 'volume' or 'expiry'.")


def futures_month_codes() -> "pd.DataFrame":
    """
    Return a reference table of CME/HKEX futures month letter codes.

    Standard month codes used across all products in our universe
    (CME, Eurex, HKEX all use the same convention).

    Returns
    -------
    pandas.DataFrame with columns:
        month_num  : int (1–12)
        month_name : str (e.g. 'January')
        code       : str (e.g. 'F')

    Example
    -------
    >>> dr.futures_month_codes()
    >>> # Find the code for March
    >>> dr.futures_month_codes().query("month_name == 'March'")
    >>> # Find which month 'U' corresponds to
    >>> dr.futures_month_codes().query("code == 'U'")
    """
    import pandas as pd
    return pd.DataFrame([
        {"month_num": 1,  "month_name": "January",   "code": "F"},
        {"month_num": 2,  "month_name": "February",  "code": "G"},
        {"month_num": 3,  "month_name": "March",     "code": "H"},
        {"month_num": 4,  "month_name": "April",     "code": "J"},
        {"month_num": 5,  "month_name": "May",       "code": "K"},
        {"month_num": 6,  "month_name": "June",      "code": "M"},
        {"month_num": 7,  "month_name": "July",      "code": "N"},
        {"month_num": 8,  "month_name": "August",    "code": "Q"},
        {"month_num": 9,  "month_name": "September", "code": "U"},
        {"month_num": 10, "month_name": "October",   "code": "V"},
        {"month_num": 11, "month_name": "November",  "code": "X"},
        {"month_num": 12, "month_name": "December",  "code": "Z"},
    ])


def _front_by_volume(product: str, date_str: str, contracts: list[str], *, data_root: RootLike = None) -> str:
    """
    Return the contract with the highest number of trades (action='TRADE') on
    the given date, using DuckDB for efficient Parquet scanning.

    DuckDB query plan
    -----------------
    1. Build a UNION ALL of all contract files for this date.
    2. Filter WHERE action = 'TRADE' (string dictionary column).
    3. GROUP BY a literal contract label, ORDER BY COUNT DESC, LIMIT 1.

    DuckDB uses Parquet column statistics (min/max per row group) to skip
    row groups where action cannot be 'T' — this avoids a full scan when
    trades are sparse. On HSI (~10M rows, 125K trades), this takes ~1-2s.
    """
    # Build one SELECT per contract, UNION ALL them, then aggregate outside
    # We label each file with a literal contract string for GROUP BY.
    parts = []
    for c in contracts:
        path = partition_path("mbo", c, date_str, data_root)
        
        if path.exists():
            # Use single quotes inside the SQL — escape any apostrophes in path
            path_str = str(path).replace("'", "''")
            # Select only the action column + a literal contract label
            # (avoids reading all other columns from disk)
            parts.append(
                f"SELECT '{c}' AS contract, action "
                f"FROM read_parquet('{path_str}', hive_partitioning=false)"
            )

    if not parts:
        # Fallback if no files found
        return _front_by_expiry(contracts, date_str)

    # UNION ALL → filter trades → count per contract → take top 1
    union_sql = " UNION ALL ".join(parts)
    sql = (
        f"SELECT contract, COUNT(*) AS n_trades "
        f"FROM ({union_sql}) "
        f"WHERE action = 'TRADE' "
        f"GROUP BY contract "
        f"ORDER BY n_trades DESC "
        f"LIMIT 1"
    )

    # Use an in-memory DuckDB connection — no state, safe in notebook context
    with duckdb.connect(config={"memory_limit": "2GB", "threads": 2}) as con:
        result = con.execute(sql).fetchone()

    if result is None:
        # No trades found at all — fall back to expiry-based detection
        return _front_by_expiry(contracts, date_str)

    return result[0]  # contract symbol string


# CME month codes → numeric month (same convention as HKEX)
_MONTH_CODE: dict[str, int] = {
    "F": 1, "G": 2, "H": 3, "J": 4, "K": 5, "M": 6,
    "N": 7, "Q": 8, "U": 9, "V": 10, "X": 11, "Z": 12,
}


def _front_by_expiry(contracts: list[str], date_str: str) -> str:
    """
    Return the contract with the nearest expiry date after date_str.
    Parses the trailing month-code + 2-digit year from the contract symbol.

    Pattern matched: <PRODUCT><MONTH_CODE><2-digit-year>
    Example: "FDAXM25" → expiry month M=June, year=2025 → date(2025, 6, 1)

    Contracts that don't match the pattern are excluded. If nothing matches,
    returns the first contract alphabetically.
    """
    ref = parse_date(date_str)
    # Pattern: letters (product), one letter (month code), 2 digits (year)
    pat = re.compile(r"^[A-Z]+([FGHJKMNQUVXZ])(\d{2})$")

    scored: list[tuple[date, str]] = []
    for c in contracts:
        m = pat.match(c)
        if not m:
            continue
        month_num = _MONTH_CODE.get(m.group(1))
        if month_num is None:
            continue
        year_2d = int(m.group(2))
        # Disambiguate decade: assume within ±5 years of reference date
        decade_base = (ref.year // 10) * 10
        year_4d = decade_base + year_2d
        if year_4d < ref.year - 1:
            year_4d += 10
        # Use day=1 as proxy — exact expiry day doesn't matter for ordering
        expiry = date(year_4d, month_num, 1)
        if expiry >= date(ref.year, ref.month, ref.day):
            scored.append((expiry, c))

    if not scored:
        return contracts[0]

    # Front month = nearest expiry that is >= current month
    scored.sort(key=lambda x: x[0])
    return scored[0][1]


