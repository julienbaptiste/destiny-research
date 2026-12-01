"""Deterministic, lagged observed-liquidity selection (R0.5 baseline)."""
from __future__ import annotations

from datetime import date, timedelta

import pyarrow as pa

from ingestion.calendars import historical_calendar
from .liquidity import (
    Metric, Reference, SelectionUnavailable, aggregate_liquidity,
    resolve_window, scheduled_intervals,
)
from .paths import DateLike, RootLike, parse_date

POLICY_VERSION = "r0.5.lagged_liquidity.v1"
_MONTHS = "FGHJKMNQUVXZ"
_DAY = timedelta(days=1)
_SCHEMA = pa.schema([
    ("trading_date", pa.date32()), ("contract", pa.string()),
    ("reference_date", pa.date32()), ("reference_volume", pa.uint64()),
    ("reference_n_trades", pa.uint64()), ("decision_ts", pa.uint64()),
    ("effective_ts", pa.uint64()), ("reference_end_ts", pa.uint64()),
    ("is_roll", pa.bool_()), ("status", pa.string()), ("reason", pa.string()),
    ("window", pa.string()), ("reference", pa.string()), ("metric", pa.string()),
    ("policy_version", pa.string()), ("calendar_version", pa.string()),
])


def _maturity(contract: str) -> tuple[int, int]:
    """Canonical symbols use two-digit years; current corpus is 2000–2099."""
    return 2000 + int(contract[-2:]), _MONTHS.index(contract[-3]) + 1


def _expiry_guard(product: str, contract: str, day: date) -> bool:
    """Conservative full-day eligibility guard, NOT a universal expiry calendar.

    Previous positive activity establishes observed existence, not future
    listing/status. Reject past maturity months and the entire scheduled
    last trading day of the current month. Reviewed scope only. Unknown
    current-month rules fail rather than assume day one or month end.
    """
    maturity = _maturity(contract)
    target_month = (day.year, day.month)
    if maturity != target_month:
        return maturity > target_month
    if product in ("NIY", "NKD") and date(2025, 1, 1) <= day <= date(2026, 2, 28):
        # Reviewed ordinary Nikkei rule: Thursday before second Friday.
        # No intraday expiry-day exposure in this baseline. Calendar gaps
        # are independently rejected, including Jan 9 2025.
        first = day.replace(day=1)
        second_friday = first + timedelta(days=(4 - first.weekday()) % 7 + 7)
        return day < second_friday - _DAY
    if product in ("HSI", "MHI", "HHI", "MCH") and maturity == (2026, 2):
        return day < date(2026, 2, 26)
    # Current corpus ES Oct and Eurex May are not quarterly maturity months.
    # Unexpected current-month contracts require contract-specific evidence.
    raise SelectionUnavailable(f"Unqualified expiry rule for {contract} on {day}")


def _choose(product: str, day: date, liquidity: pa.Table, metric: Metric) -> dict:
    """Pure ranking; deterministic ties by earlier maturity then symbol."""
    candidates = []
    for row in liquidity.to_pylist():
        if row[metric] > 0 and _expiry_guard(product, row["contract"], day):
            candidates.append(row)
    if not candidates:
        raise SelectionUnavailable("No positive eligible reference liquidity")
    return min(candidates, key=lambda row: (-row[metric], _maturity(row["contract"]), row["contract"]))


def _validate(metric: str, reference: str) -> None:
    if metric not in ("volume", "n_trades"):
        raise ValueError("metric must be volume or n_trades")
    if reference not in ("window", "exchange"):
        raise ValueError("reference must be window or exchange")


def _decision(product, day, calendar, window, reference, metric, root):
    target = scheduled_intervals(calendar, day, window)
    if not target:
        return dict(status="closed", reason="No scheduled target interval")
    effective = target[0].start_ns
    # Look back only over known closures. Never skip unknown calendar dates,
    # missing reference files, or a zero-activity reference to find a winner.
    previous = day - _DAY
    reference_window = window if reference == "window" else "exchange"
    while True:
        intervals = scheduled_intervals(calendar, previous, reference_window)
        if intervals:
            break
        previous -= _DAY
    end = intervals[-1].end_ns
    if end > effective:
        raise SelectionUnavailable("Reference interval not complete before target starts")
    # Decision is scheduled at target opening using the preceding reference.
    # Zero computation/publication delay is a model assumption; reference end
    # must precede or equal decision. No target data is consulted for ranking.
    liquidity = aggregate_liquidity(product, intervals, data_root=root)
    chosen = _choose(product, day, liquidity, metric)
    return dict(status="selected", contract=chosen["contract"],
                reference_date=previous, reference_volume=chosen["volume"],
                reference_n_trades=chosen["n_trades"], decision_ts=effective,
                effective_ts=effective, reference_end_ts=end)


def get_roll_schedule(product: str, start: DateLike, end: DateLike, *,
                      window: str | None = None, metric: Metric = "volume",
                      reference: Reference = "window",
                      data_root: RootLike = None) -> pa.Table:
    """Build the causal baseline schedule for an inclusive trading-date range.

    Parameters
    ----------
    product : str
        Registered product, not a contract.
    start, end : str or datetime.date
        Inclusive scheduled trading dates (not provider partition labels).
    window : str, optional
        Target Research observation window, or "exchange" for full session.
        Required for products with multiple Research windows.
    metric : {"volume", "n_trades"}, default "volume"
        Rank by sum(size) of eligible canonical TRADE rows, or their count.
    reference : {"window", "exchange"}, default "window"
        Previous corresponding completed window or previous full exchange
        session, respectively. Independent of target window.
    data_root : str or pathlib.Path, optional
        Override configured data directory.

    Returns
    -------
    pyarrow.Table
        One row per civil date: selected, closed or unavailable, with
        reference date, both liquidity metrics, exact UTC ns decision and
        effective timestamps, policy/calendar versions and failure reason.
        is_roll compares adjacent selected trading dates across known closures;
        null for the first selection or after an unavailable date.

    Notes
    -----
    Independent daily argmax: no hysteresis, smoothing, mandatory forward
    maturity roll or tie-dependent incumbent. Back-and-forth is permitted.
    Ties choose the earlier maturity then symbol. Freeze within target window.
    Candidate universe uses only reference files, never target availability.
    Positive prior activity plus conservative expiry guard is not a full
    point-in-time instrument master. Complete acquisition/listing and actual
    market status are not certified. Unknown dates, partial reference label
    sets, missing references and no eligible liquidity yield unavailable.
    Do not substitute another contract after seeing target data.
    """
    _validate(metric, reference)
    name = resolve_window(product, window)
    first, last = parse_date(start), parse_date(end)
    if last < first:
        raise ValueError("end must be >= start")
    calendar = historical_calendar(product)
    rows = []
    previous_contract = None
    for offset in range((last - first).days + 1):
        day = first + timedelta(days=offset)
        row = dict(trading_date=day, window=name, reference=reference, metric=metric,
                   policy_version=POLICY_VERSION, calendar_version=calendar.version)
        try:
            row.update(_decision(product, day, calendar, name, reference, metric, data_root))
        except SelectionUnavailable as exc:
            row.update(status="unavailable", reason=str(exc))
        if row["status"] == "selected":
            row["is_roll"] = None if previous_contract is None else row["contract"] != previous_contract
            previous_contract = row["contract"]
        elif row["status"] == "unavailable":
            previous_contract = None
        rows.append(row)
    return pa.Table.from_pylist(rows, schema=_SCHEMA)


def get_front_contract(product: str, date: DateLike, *,
                       window: str | None = None, metric: Metric = "volume",
                       reference: Reference = "window",
                       data_root: RootLike = None) -> str:
    """Select the most liquid observed outright using strictly prior data.

    Parameters
    ----------
    product : str
        Registered product.
    date : str or datetime.date
        Target scheduled trading date (not physical partition date).
    window : str, optional
        Target named Research window, or "exchange" for full session.
        Required for NIY/NKD because they have multiple named windows.
    metric : {"volume", "n_trades"}, default "volume"
        Executed lot volume (sum of size) or canonical TRADE row count.
    reference : {"window", "exchange"}, default "window"
        Previous corresponding window or previous full scheduled session.
    data_root : str or pathlib.Path, optional
        Override configured data directory.

    Returns
    -------
    str
        Selected outright contract symbol, frozen for the target window.

    Raises
    ------
    ValueError
        Invalid arguments or unavailable selection. No silent fallback.

    Notes
    -----
    Uses ts_recv, half-open scheduled intervals and excludes snapshot/bad
    receive-clock rows. Ties use earlier maturity then symbol. Daily argmax
    can roll backwards; no hysteresis or mandatory monotonic roll. No target
    file or target volume is used. Known expiry-day contracts are excluded
    conservatively for the entire target day. Prior observed existence is not
    a point-in-time listing master. See get_roll_schedule for full evidence
    and limitations; the model assumes the prior reference is available at
    the target opening (zero processing/publication delay).

    Examples
    --------
    >>> get_front_contract("NIY", "2025-06-16", window="asia")
    >>> get_front_contract("NIY", "2025-06-16", window="us",
    ...                    metric="n_trades", reference="exchange")
    """
    row = get_roll_schedule(product, date, date, window=window, metric=metric,
                            reference=reference, data_root=data_root).to_pylist()[0]
    if row["status"] != "selected":
        raise SelectionUnavailable(f"{product}/{date}: {row['status']}: {row['reason']}")
    return row["contract"]
