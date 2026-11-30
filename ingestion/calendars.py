"""Versioned scheduled product calendars for the historical Research corpus.

No calendar is an actual market-status feed or an instrument-expiry calendar.
Unknown dates are absent from SessionCalendar and raise KeyError on forward
lookup; reverse lookup returning None is NOT proof that the market was closed.
The calendar never changes physical provider partition labels or Research
observation windows. In particular, HKEX T+1 is assigned to the next business
day, not the physical file label.

Source and scope decisions are recorded in docs/temporal_contract.md.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, time, timedelta
from types import MappingProxyType

from ingestion.sessions import (
    SessionCalendar, SessionInterval, hkex_after_hours_interval,
    local_interval, regular_session_intervals, session_profile,
)

VERSION = "r0.4.calendar.2026-11-30.v1"
_ONE_DAY = timedelta(days=1)


@dataclass(frozen=True, slots=True)
class CalendarScope:
    """Reviewed scheduled product range; not a claim of market data coverage."""

    start: date
    end: date
    unknown_dates: tuple[date, ...]
    sources: tuple[str, ...]
    qualification: str


_CME_SOURCES = (
    "https://www.cmegroup.com/education/lessons/nikkei-product-overview",
    "https://www.cmegroup.com/markets/equities/sp-500-and-nasdaq-100-futures.html",
    "https://www.cmegroup.com/globex/files/2025-mep-holiday-calendar.pdf",
    "https://www.cmegroup.com/trading-hours.html",
    "https://www.cmegroup.com/media-room/press-releases/2025/12/30/cme_group_announcestradinghoursforusnationaldayofmourningtohonor.html",
)
_EUREX_SOURCES = (
    "https://www.eurex.com/resource/blob/4242284/1c8da6dc2702d508ee2a4740654ea77d/data/tradingcalendar_2025_en.pdf",
)
_HKEX_SOURCES = (
    "https://www.hkex.com.hk/services/trading/derivatives/overview/trading-calendar-and-holiday-schedule?sc_lang=en",
    "https://www.hkex.com.hk/-/media/HKEX-Market/Services/Circulars-and-Notices/Participant-and-Members-Circulars/SEHK/2025/MO_DT_264_25_e.pdf",
    "https://www.hkex.com.hk/Global/Exchange/FAQ/Derivatives-Market?sc_lang=en",
    "https://www.hkex.com.hk/Services/Trading/Derivatives/Overview/Trading-Mechanism/After-Hours-Trading?sc_lang=en",
    "https://www.hkex.com.hk/Services/Trading-hours-and-Severe-Weather-Arrangements/Trading-Hours/Derivatives-Market?sc_lang=en",
)


def _days(start: date, end: date):
    """Yield inclusive civil dates without inferring exchange membership."""
    for offset in range((end - start).days + 1):
        yield start + timedelta(days=offset)


# CME holiday processing notices identify exceptional dates, but are NOT
# product-level trading-hour tables. Exclude affected trade dates and adjacent
# business days conservatively until the actual product schedules are sourced.
# This includes the mourning day and the Thanksgiving outage period.
_CME_UNREVIEWED = frozenset(date.fromisoformat(label) for label in (
    "2025-01-01", "2025-01-02", "2025-01-09", "2025-01-10",
    "2025-01-17", "2025-01-20", "2025-01-21",
    "2025-02-14", "2025-02-17", "2025-02-18",
    "2025-04-17", "2025-04-18", "2025-04-21",
    "2025-05-23", "2025-05-26", "2025-05-27",
    "2025-06-18", "2025-06-19", "2025-06-20",
    "2025-07-03", "2025-07-04", "2025-07-07",
    "2025-08-29", "2025-09-01", "2025-09-02",
    "2025-11-26", "2025-11-27", "2025-11-28", "2025-12-01",
    "2025-12-24", "2025-12-25", "2025-12-26", "2025-12-29",
    "2025-12-31", "2026-01-01", "2026-01-02", "2026-01-05",
    "2026-01-16", "2026-01-19", "2026-01-20",
    "2026-02-13", "2026-02-16", "2026-02-17",
))

# The 2025 Eurex calendar explicitly closes all derivatives on May 1
# and Swiss equity index derivatives on May 29. Other May country-specific
# closures do not apply to FDAX/FESX/FSMI.
_EUREX_COMMON_CLOSED = frozenset((date(2025, 5, 1),))
_EUREX_SWISS_CLOSED = frozenset((date(2025, 5, 29),))
_HKEX_CLOSED = frozenset(date(2026, 2, day) for day in (17, 18, 19))
_HKEX_HALF_DAY = date(2026, 2, 16)

# Explicit scope by product, not provider file dates inferred at runtime.
_SCOPES = MappingProxyType({
    "ES": (date(2025, 10, 1), date(2025, 10, 31)),
    "NIY": (date(2025, 1, 1), date(2026, 2, 27)),
    "NKD": (date(2025, 1, 1), date(2026, 2, 27)),
    "FDAX": (date(2025, 5, 1), date(2025, 5, 31)),
    "FESX": (date(2025, 5, 1), date(2025, 5, 31)),
    "FSMI": (date(2025, 5, 1), date(2025, 5, 31)),
    # Include March 2 so the final observed Friday evening can be assigned.
    **{p: (date(2026, 2, 1), date(2026, 3, 2)) for p in ("HSI", "MHI", "HHI", "MCH")},
})


def calendar_scope(product: str) -> CalendarScope:
    """Describe the versioned coverage and explicitly unresolved trade dates.

    Parameters
    ----------
    product : str
        Registered product with an audited calendar scope.

    Returns
    -------
    CalendarScope
        Inclusive scheduled coverage, omitted dates, source URLs and
        qualification level. CME coverage is a conservative ordinary-day
        schedule, not fully verified historical holiday coverage.

    Raises
    ------
    KeyError
        No reviewed calendar scope for the product.
    """
    profile = session_profile(product)
    start, end = _SCOPES[product]
    if profile == "CME_EQUITY":
        unknown = tuple(d for d in sorted(_CME_UNREVIEWED) if start <= d <= end)
        return CalendarScope(start, end, unknown, _CME_SOURCES, "ordinary_template_partial_holidays")
    if profile in ("EUREX_EXTENDED", "EUREX_STANDARD"):
        return CalendarScope(start, end, (), _EUREX_SOURCES, "published_scheduled_product_calendar")
    if profile == "HKEX_INDEX":
        return CalendarScope(start, end, (), _HKEX_SOURCES, "published_scheduled_product_calendar")
    raise ValueError(f"No historical calendar builder for {product}/{profile}")


def historical_calendar(product: str) -> SessionCalendar:
    """Build the reviewed scheduled product calendar for the current corpus.

    Parameters
    ----------
    product : str
        Product ticker, not a contract symbol.

    Returns
    -------
    SessionCalendar
        Explicit versioned intervals. Known closures return an empty tuple;
        unresolved or out-of-scope dates raise KeyError. The caller must
        inspect calendar_scope() before requiring continuous coverage.

    Notes
    -----
    This is scheduled continuous trading at product level. It does NOT
    determine contract listing, expiry-specific closing times, actual market
    status, halts, auctions, block-trade eligibility, or data completeness.
    CME holidays remain partially unresolved; no weekday fallback is used
    outside the explicit scope or on those dates. HKEX evening sessions
    follow the next business date, including Friday-to-Monday.
    """
    scope = calendar_scope(product)
    profile = session_profile(product)
    entries: dict[date, tuple[SessionInterval, ...]] = {}
    unknown = set(scope.unknown_dates)
    if profile == "HKEX_INDEX":
        # January 30 is the preceding ordinary business day for February 2.
        # The final February 27 evening is assigned to March 2. March 2's
        # outgoing evening would belong to a date outside this calendar.
        previous_business_day = date(2026, 1, 30)
        for day in _days(scope.start, scope.end):
            if day.weekday() >= 5 or day in _HKEX_CLOSED:
                entries[day] = ()
                continue
            evening = () if previous_business_day == _HKEX_HALF_DAY else (
                hkex_after_hours_interval(previous_business_day),
            )
            daytime = ((local_interval(day, time(9, 15), time(12, 30), "Asia/Hong_Kong"),)
                       if day == _HKEX_HALF_DAY else regular_session_intervals(product, day))
            entries[day] = evening + daytime
            previous_business_day = day
    else:
        for day in _days(scope.start, scope.end):
            if day in unknown:
                continue
            if (day.weekday() >= 5 or
                    (profile.startswith("EUREX") and day in _EUREX_COMMON_CLOSED) or
                    (product == "FSMI" and day in _EUREX_SWISS_CLOSED)):
                entries[day] = ()
            else:
                entries[day] = regular_session_intervals(product, day)
    return SessionCalendar(product, VERSION, entries)
