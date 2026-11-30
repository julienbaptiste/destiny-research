"""Normative tests for UTC arithmetic, templates and explicit calendar resolution."""
from datetime import date, datetime, time, timezone
import os
import time as system_time

import pytest

from ingestion.market_config import MARKET_CONFIG
from ingestion.research_windows import RESEARCH_WINDOWS, research_intervals
from ingestion.sessions import (
    NS_PER_SECOND, SessionCalendar, SessionInterval, datetime_to_ns,
    hkex_after_hours_interval, local_boundary_ns, regular_session_intervals,
    SESSION_PROFILES, session_profile, session_where_clause, utc_day_bounds,
)


def ns(day, hour=0, minute=0):
    return datetime_to_ns(datetime(day.year, day.month, day.day, hour, minute, tzinfo=timezone.utc))


@pytest.mark.parametrize("product", ["ES", "NIY", "NKD"])
@pytest.mark.parametrize("day,start,end", [
    (date(2025, 3, 7), 14, 21),
    (date(2025, 3, 10), 13, 20),
    (date(2025, 11, 3), 14, 21),
    (date(2030, 7, 1), 13, 20),
])
def test_us_research_dst(product, day, start, end):
    assert research_intervals(product, day, "us") == (
        SessionInterval(ns(day, start, 30), ns(day, end)),
    )


@pytest.mark.parametrize("product", ["NIY", "NKD"])
def test_asia_window_fixed(product):
    day = date(2025, 3, 10)
    assert research_intervals(product, day, "asia") == (
        SessionInterval(ns(day, 1), ns(day, 6, 15)),
    )


@pytest.mark.parametrize("product", ["FDAX", "FESX", "FSMI"])
@pytest.mark.parametrize("day,offset", [(date(2025, 3, 10), 1), (date(2025, 3, 31), 2)])
def test_europe_dst_divergence(product, day, offset):
    assert research_intervals(product, day, "europe") == (
        SessionInterval(ns(day, 8-offset), ns(day, 22-offset)),
    )
    start = ns(day, 0, 10) if product != "FSMI" else ns(day, 7-offset, 50)
    assert regular_session_intervals(product, day) == (SessionInterval(start, ns(day, 22-offset)),)


@pytest.mark.parametrize("day,opening,closing", [
    (date(2025, 3, 10), 22, 21),
    (date(2025, 11, 3), 23, 22),
])
def test_cme_sunday_open(day, opening, closing):
    from datetime import timedelta
    sunday = day - timedelta(days=1)
    interval, = regular_session_intervals("ES", day)
    assert interval == SessionInterval(ns(sunday, opening), ns(day, closing))
    cal = SessionCalendar("ES", "fixture", {day: (interval,)})
    assert cal.trading_date(interval.start_ns - 1) is None
    assert cal.trading_date(interval.start_ns) == day
    assert cal.trading_date(interval.end_ns - 1) == day
    assert cal.trading_date(interval.end_ns) is None


@pytest.mark.parametrize("product", ["HSI", "MHI", "HHI", "MCH"])
def test_hkex_lunch(product):
    day = date(2026, 2, 3)
    am, pm = research_intervals(product, day, "day")
    assert (am, pm) == regular_session_intervals(product, day)
    assert am == SessionInterval(ns(day, 1, 15), ns(day, 4))
    assert pm == SessionInterval(ns(day, 5), ns(day, 8, 30))
    assert am.contains(am.end_ns - 1)
    assert not am.contains(am.end_ns)
    assert not pm.contains(pm.start_ns - 1)
    assert pm.contains(pm.start_ns)


def test_hkex_friday_evening_to_monday_and_rule_change():
    friday = date(2026, 7, 17)
    monday = date(2026, 7, 20)
    evening = hkex_after_hours_interval(friday)
    assert evening == SessionInterval(ns(friday, 9, 15), ns(friday, 19))
    assert hkex_after_hours_interval(monday).start_ns == ns(monday, 9)
    cal = SessionCalendar("HSI", "fixture", {
        monday: (evening, *regular_session_intervals("HSI", monday))
    })
    assert cal.trading_date(evening.end_ns - 1) == monday
    assert cal.trading_date(evening.end_ns) is None
    with pytest.raises(ValueError):
        hkex_after_hours_interval(date(2027, 3, 1))


def test_calendar_explicit_closures_shortened_sessions_and_unknown_dates():
    closed, short = date(2025, 12, 25), date(2025, 12, 26)
    interval = SessionInterval(ns(short, 14), ns(short, 18))
    cal = SessionCalendar("ES", "synthetic-exception", {closed: (), short: (interval,)})
    assert not cal.is_trading_day(closed)
    assert cal.is_trading_day(short)
    assert cal.trading_date(interval.end_ns) is None
    with pytest.raises(KeyError):
        cal.is_trading_day(date(2025, 12, 24))
    with pytest.raises(ValueError):
        SessionCalendar("ES", "bad", {closed: (interval,), short: (interval,)})


def test_integer_predicate_and_validation():
    intervals = (SessionInterval(1, 5), SessionInterval(7, 9))
    assert session_where_clause(intervals) == (
        '(("ts_recv" >= 1 AND "ts_recv" < 5) OR ("ts_recv" >= 7 AND "ts_recv" < 9))'
    )
    assert session_where_clause(()) == "FALSE"
    with pytest.raises(ValueError):
        session_where_clause(intervals, "ts_recv; DROP TABLE x")
    with pytest.raises(ValueError):
        SessionInterval(5, 5)
    with pytest.raises(TypeError):
        SessionInterval(1.0, 2)
    with pytest.raises(ValueError):
        research_intervals("NIY", date(2025, 1, 1), "default")


def test_ambiguous_nonexistent_and_naive_time_rejected():
    with pytest.raises(ValueError):
        local_boundary_ns(date(2025, 3, 9), time(2, 30), "America/New_York")
    with pytest.raises(ValueError):
        local_boundary_ns(date(2025, 11, 2), time(1, 30), "America/New_York")
    with pytest.raises(ValueError):
        datetime_to_ns(datetime(2025, 1, 1))


@pytest.mark.skipif(not hasattr(system_time, "tzset"), reason="POSIX host timezone test")
def test_host_timezone_independence(monkeypatch):
    day = date(2025, 3, 30)
    original = os.environ.get("TZ")
    expected = utc_day_bounds(day)
    try:
        for zone in ("UTC", "Europe/Paris", "America/New_York"):
            monkeypatch.setenv("TZ", zone)
            system_time.tzset()
            assert utc_day_bounds(day) == expected
            assert expected.end_ns - expected.start_ns == 86400 * NS_PER_SECOND
    finally:
        if original is None:
            monkeypatch.delenv("TZ", raising=False)
        else:
            monkeypatch.setenv("TZ", original)
        system_time.tzset()


def test_duckdb_predicate_exact_nanosecond_boundaries():
    import duckdb

    day = date(2026, 2, 3)
    am, pm = research_intervals("HSI", day, "day")
    points = [
        am.start_ns - 1, am.start_ns, am.end_ns - 1, am.end_ns,
        pm.start_ns - 1, pm.start_ns, pm.end_ns - 1, pm.end_ns,
    ]
    with duckdb.connect() as con:
        con.execute("CREATE TABLE events (ts_recv UBIGINT)")
        con.executemany("INSERT INTO events VALUES (?)", [(p,) for p in points])
        for zone in ("UTC", "Europe/Paris", "America/New_York"):
            con.execute(f"SET TimeZone = '{zone}'")
            result = con.execute(
                f"SELECT ts_recv FROM events WHERE {session_where_clause((am, pm))} "
                "ORDER BY ts_recv"
            ).fetchall()
            assert result == [(p,) for p in (am.start_ns, am.end_ns - 1, pm.start_ns, pm.end_ns - 1)]


@pytest.mark.parametrize("product", sorted(MARKET_CONFIG))
def test_registry_profiles_resolve(product):
    """Every registered product must reference valid and executable profiles."""
    cfg = MARKET_CONFIG[product]
    assert cfg["session_profile"] in SESSION_PROFILES
    assert isinstance(cfg["research_windows"], tuple)
    assert len(set(cfg["research_windows"])) == len(cfg["research_windows"])
    day = date(2026, 2, 3)
    assert regular_session_intervals(product, day)
    for window in cfg["research_windows"]:
        assert window in RESEARCH_WINDOWS
        assert research_intervals(product, day, window)


def test_new_product_reuses_profiles_without_engine_changes(monkeypatch):
    """A synthetic product can reuse the existing CME and US profiles."""
    monkeypatch.setitem(MARKET_CONFIG, "TEST_NEW", {
        "session_profile": "CME_EQUITY",
        "research_windows": ("us",),
    })
    day = date(2025, 3, 10)
    assert regular_session_intervals("TEST_NEW", day) == regular_session_intervals("ES", day)
    assert research_intervals("TEST_NEW", day, "us") == research_intervals("ES", day, "us")
    calendar = SessionCalendar("TEST_NEW", "fixture", {
        day: regular_session_intervals("TEST_NEW", day),
    })
    assert calendar.is_trading_day(day)
    with pytest.raises(ValueError):
        research_intervals("TEST_NEW", day, "asia")


def test_unknown_registry_profiles_fail_explicitly(monkeypatch):
    monkeypatch.setitem(MARKET_CONFIG, "TEST_BAD", {
        "session_profile": "UNKNOWN",
        "research_windows": ("unknown",),
    })
    day = date(2026, 2, 3)
    with pytest.raises(ValueError, match="Unknown session profile"):
        session_profile("TEST_BAD")
    with pytest.raises(ValueError, match="Unknown Research window"):
        research_intervals("TEST_BAD", day, "unknown")
    with pytest.raises(ValueError):
        regular_session_intervals("UNKNOWN_PRODUCT", day)
