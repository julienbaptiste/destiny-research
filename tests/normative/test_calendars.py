"""Scheduled calendar regressions; no historical disk required."""
from datetime import date, time, timedelta

import pytest

from ingestion.calendars import VERSION, calendar_scope, historical_calendar
from ingestion.market_config import MARKET_CONFIG
from ingestion.sessions import local_boundary_ns, regular_session_intervals


@pytest.mark.parametrize("product", sorted(MARKET_CONFIG))
def test_explicit_scope_and_version(product):
    scope = calendar_scope(product)
    cal = historical_calendar(product)
    assert cal.version == VERSION
    assert scope.sources
    with pytest.raises(KeyError):
        cal.session_intervals(date(2030, 1, 2))


@pytest.mark.parametrize("product", ("NIY", "NKD"))
def test_cme_unknown_holiday_not_closed_or_regular(product):
    cal = historical_calendar(product)
    scope = calendar_scope(product)
    holiday = date(2025, 11, 27)
    assert holiday in scope.unknown_dates
    assert scope.qualification == "ordinary_template_partial_holidays"
    with pytest.raises(KeyError):
        cal.is_trading_day(holiday)
    assert cal.session_intervals(date(2025, 10, 5)) == ()
    monday = date(2025, 10, 6)
    interval, = cal.session_intervals(monday)
    assert interval.start_ns == local_boundary_ns(date(2025, 10, 5), time(17), "America/Chicago")
    assert cal.trading_date(interval.start_ns) == monday
    assert cal.trading_date(interval.end_ns) is None


def test_eurex_may_product_specific_closure():
    day = date(2025, 5, 29)
    assert historical_calendar("FSMI").session_intervals(day) == ()
    for product in ("FDAX", "FESX"):
        cal = historical_calendar(product)
        assert cal.session_intervals(day) == regular_session_intervals(product, day)
        assert cal.session_intervals(date(2025, 5, 1)) == ()


@pytest.mark.parametrize("product", ("HSI", "MHI", "HHI", "MCH"))
def test_hkex_lunar_new_year_and_evening_assignment(product):
    cal = historical_calendar(product)
    day = date(2026, 2, 16)
    evening, morning = cal.session_intervals(day)
    tz = "Asia/Hong_Kong"
    assert evening.start_ns == local_boundary_ns(date(2026, 2, 13), time(17, 15), tz)
    assert cal.trading_date(evening.start_ns) == day
    assert morning.start_ns == local_boundary_ns(day, time(9, 15), tz)
    assert morning.end_ns == local_boundary_ns(day, time(12, 30), tz)
    assert cal.trading_date(morning.end_ns) is None
    for closed in (17, 18, 19):
        assert cal.session_intervals(date(2026, 2, closed)) == ()
    # No AHT on the half day or holidays; do not jump back to Feb 13.
    resumed = date(2026, 2, 20)
    assert cal.session_intervals(resumed) == regular_session_intervals(product, resumed)
    assert cal.trading_date(local_boundary_ns(day, time(17, 15), tz)) is None


def test_hkex_boundary_evenings_and_weekend():
    cal = historical_calendar("HSI")
    tz = "Asia/Hong_Kong"
    for opening, target in ((date(2026, 1, 30), date(2026, 2, 2)),
                            (date(2026, 2, 27), date(2026, 3, 2))):
        assert cal.trading_date(local_boundary_ns(opening, time(17, 15), tz)) == target
        assert cal.trading_date(local_boundary_ns(opening + timedelta(days=1),
                                                   time(3), tz)) is None
    assert not cal.is_trading_day(date(2026, 2, 28))
    with pytest.raises(KeyError):
        cal.session_intervals(date(2026, 3, 3))
