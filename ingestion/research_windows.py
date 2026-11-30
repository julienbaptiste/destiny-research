"""Research observation windows; independent of exchange trading calendars.

These are filters, not storage or trade-eligibility policies. A window is a
local civil-date convention and may be intersected with verified exchange
intervals by the caller when actual market-open coverage is required.
"""
from datetime import date, time

from ingestion.sessions import SessionInterval, local_interval

_WINDOWS = {
    "ES": {"us": ("America/New_York", ((time(9, 30), time(16)),))},
    **{
        product: {
            "asia": ("Asia/Tokyo", ((time(10), time(15, 15)),)),
            "us": ("America/New_York", ((time(9, 30), time(16)),)),
        }
        for product in ("NIY", "NKD")
    },
    **{
        product: {"europe": ("Europe/Berlin", ((time(8), time(22)),))}
        for product in ("FDAX", "FESX", "FSMI")
    },
    **{
        product: {
            "day": ("Asia/Hong_Kong", ((time(9, 15), time(12)), (time(13), time(16, 30))))
        }
        for product in ("HSI", "MHI", "HHI", "MCH")
    },
}


def research_intervals(product: str, day: date, window: str) -> tuple[SessionInterval, ...]:
    """Require an explicit named window; unknown names never fall back silently."""
    try:
        zone, ranges = _WINDOWS[product][window]
    except KeyError as exc:
        raise ValueError(f"Unknown Research window: {product}/{window}") from exc
    return tuple(local_interval(day, start, end, zone) for start, end in ranges)
