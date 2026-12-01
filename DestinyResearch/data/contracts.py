"""Contract reference helpers and causal public selector."""
from __future__ import annotations

from typing import TYPE_CHECKING

from .roll import get_front_contract

if TYPE_CHECKING:
    import pandas as pd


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
