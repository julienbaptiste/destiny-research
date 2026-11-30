"""Research observation windows; independent of exchange trading calendars.

These are filters, not storage or trade-eligibility policies. A window is a
local civil-date convention and may be intersected with verified exchange
intervals by the caller when actual market-open coverage is required.
"""
from datetime import date, time

from types import MappingProxyType

from ingestion.market_config import MARKET_CONFIG
from ingestion.sessions import SessionInterval, local_interval

# Named observation profiles, independent of the instrument universe.
RESEARCH_WINDOWS = MappingProxyType({
    "us": ("America/New_York", ((time(9, 30), time(16)),)),
    "asia": ("Asia/Tokyo", ((time(10), time(15, 15)),)),
    "europe": ("Europe/Berlin", ((time(8), time(22)),)),
    "day": ("Asia/Hong_Kong", ((time(9, 15), time(12)), (time(13), time(16, 30)))),
})


def research_intervals(product: str, day: date, window: str) -> tuple[SessionInterval, ...]:
    """Resolve an explicitly enabled observation profile from the registry."""
    try:
        enabled = MARKET_CONFIG[product]["research_windows"]
        zone, ranges = RESEARCH_WINDOWS[window]
    except KeyError as exc:
        raise ValueError(f"Unknown Research window: {product}/{window}") from exc
    if window not in enabled:
        raise ValueError(f"Research window not enabled: {product}/{window}")
    return tuple(local_interval(day, start, end, zone) for start, end in ranges)
