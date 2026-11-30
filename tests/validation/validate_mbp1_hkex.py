"""
tests/validation/validate_mbp1_hkex.py — MBP-1 reconstruction validator
for HKEX products using microstructure invariants (no reference feed).

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
CONTEXT
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Unlike the Databento validator (validate_mbp1_databento.py) which compares
against a purchased reference MBP-1 feed, HKEX has no reference MBP-1
available for purchase. This validator instead checks microstructure
invariants that any correctly reconstructed limit order book must satisfy.

The reconstruction engine (build_mbp1.py) is provider-agnostic and already
validated RELIABLE against Databento native MBP-1 for CME/EUREX. The risk
for HKEX is therefore in the hkex_adapter.py normalization, not in the
engine itself. These invariant checks target adapter-level issues:
  - Incorrect side mapping → crossed spreads
  - Missing fill decrements → inflated sizes, stale levels
  - Timestamp ordering → non-causal book states
  - Price continuity → gaps in the LOB

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
CHECKS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Check 1 — NO CROSSED SPREAD (RTH continuous only)
    bid_px_00 < ask_px_00 on all rows where both sides are non-null.
    Excludes pre-open and post-close auction periods where indicative
    prices can legitimately cross. This is the primary regression test
    for the synthetic CANCEL fix (2026-04-08).

Check 2 — STANDALONE TRADE PRINTS (diagnostic only)
    Under the canonical HKEX contract, ordinary TRADE/FILL/CANCEL bundles
    emit one MBP-1 row at the final CANCEL. MBP-1 TRADE rows are standalone
    prints without a resting-book mutation. Their price relative to the
    preceding quoted spread is informative, not a reconstruction invariant.
    This diagnostic does not contribute to the verdict. Validation of bundled
    executions requires a separate canonical MBO-level check.

Check 3 — SPREAD IN TICKS
    (ask_px_00 - bid_px_00) / tick_size must be >= 1 during continuous
    trading. A locked market (spread = 0) is acceptable during auctions
    but is an error during continuous trading on HKEX. Also computes
    spread distribution statistics (mean, median, p95, p99).

Check 4 — SIZE POSITIVITY
    bid_sz_00 >= 0 and ask_sz_00 >= 0 on all rows. Negative sizes
    indicate an underflow bug in the book state machine (e.g. double
    decrement from a fill). This was the symptom that revealed the
    side mapping bug (2026-04-08).

Check 5 — BOOK CONTINUITY (RTH continuous only)
    Count quoted-to-null side transitions using canonical subsequence order.
    A side may legitimately empty; the rate is a quality diagnostic with
    explicit tolerances, not proof of a reconstruction defect.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
VERDICT THRESHOLDS
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    Rates are percentages, not fractions.
    RELIABLE   : zero crossed/locked rows and negative sizes;
                 maximum per-side null-drop rate <= 0.001%.
    ACCEPTABLE : crossed/locked rates <= 0.0001%, no negative sizes;
                 maximum per-side null-drop rate <= 0.01%.
    NEEDS_WORK : any blocking check exceeds its ACCEPTABLE threshold.
    Standalone trade prints are diagnostic only.

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
USAGE
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # Single product, single date (explicit contract)
    python tests/validation/validate_mbp1_hkex.py \\
        --product HSI --contract HSIG26 --date 20260202

    # Multiple dates
    python tests/validation/validate_mbp1_hkex.py \\
        --product HSI --contract HSIG26 --date 20260202 20260203 20260204

    # All 4 HKEX products, single date
    python tests/validation/validate_mbp1_hkex.py \\
        --product HSI --contract HSIG26 --date 20260202
    python tests/validation/validate_mbp1_hkex.py \\
        --product MHI --contract MHIG26 --date 20260202
    python tests/validation/validate_mbp1_hkex.py \\
        --product HHI --contract HHIG26 --date 20260202
    python tests/validation/validate_mbp1_hkex.py \\
        --product MCH --contract MCHG26 --date 20260202

Exit codes:
    0 — all dates RELIABLE or ACCEPTABLE
    1 — one or more dates NEEDS_WORK
    2 — setup error (missing file, unknown product, etc.)
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb

# ---------------------------------------------------------------------------
# Repo root + project imports
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_REPO_ROOT))

from config import DATA_RECONSTRUCTED                         # noqa: E402
from ingestion.market_config import MARKET_CONFIG             # noqa: E402
from ingestion.schema import reconstructed_path               # noqa: E402

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# ANSI colors — consistent with validate_mbp1_databento.py
# ---------------------------------------------------------------------------

BOLD   = "\033[1m"
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
RESET  = "\033[0m"

# ---------------------------------------------------------------------------
# Verdict thresholds (percentage = 100 * violations / checked rows)
# ---------------------------------------------------------------------------
# Standalone trade prints are deliberately excluded from verdict thresholds.

_THRESHOLDS = {
    "RELIABLE": {
        "max_crossed_rate":       0.0,
        "max_locked_rate":        0.0,
        "max_size_neg_rate":      0.0,
        "max_null_drop_rate":     0.001,
    },
    "ACCEPTABLE": {
        "max_crossed_rate":       0.0001,
        "max_locked_rate":        0.0001,
        "max_size_neg_rate":      0.0,
        "max_null_drop_rate":     0.01,
    },
}


def _check_status(rate: float, threshold_key: str) -> str:
    """Classify a blocking check using the same thresholds as the verdict."""
    if rate <= _THRESHOLDS["RELIABLE"][threshold_key]:
        return "PASS"
    if rate <= _THRESHOLDS["ACCEPTABLE"][threshold_key]:
        return "ACCEPTABLE"
    return "FAIL"


# ---------------------------------------------------------------------------
# Path helper
# ---------------------------------------------------------------------------

def _our_mbp1_path(product: str, contract: str, date_str: str) -> Path:
    """
    Return the path of our reconstructed MBP-1 Parquet file for HKEX.
    Mirrors build_mbp1.py output convention.
    """
    cfg      = MARKET_CONFIG[product]
    venue    = cfg["exchange"]
    provider = cfg["provider"]
    year     = int(date_str[:4])
    month    = int(date_str[4:6])
    return reconstructed_path(
        base_dir = DATA_RECONSTRUCTED,
        provider = provider,
        venue    = venue,
        product  = product,
        contract = contract,
        year     = year,
        month    = month,
        date_str = date_str,
        schema   = "mbp1",
    )


# ---------------------------------------------------------------------------
# RTH timestamp bounds (nanoseconds UTC)
# ---------------------------------------------------------------------------

def _rth_ns_bounds(product: str, date_str: str) -> tuple[int, int, int, int]:
    """
    Return RTH nanosecond bounds for HKEX products.

    Returns (morning_start_ns, lunch_start_ns, lunch_end_ns, afternoon_end_ns).
    All HKEX products use fixed UTC with a lunch break.
    """
    cfg = MARKET_CONFIG[product]
    d = date(int(date_str[:4]), int(date_str[4:6]), int(date_str[6:]))

    def _hms_to_ns(hms: str) -> int:
        h, m, s = map(int, hms.split(":"))
        dt = datetime(d.year, d.month, d.day, h, m, s, tzinfo=timezone.utc)
        return int(dt.timestamp()) * 10**9

    rth_start = _hms_to_ns(cfg["rth_start_utc"])
    rth_end   = _hms_to_ns(cfg["rth_end_utc"])
    lunch_s   = _hms_to_ns(cfg["lunch_break_start"])
    lunch_e   = _hms_to_ns(cfg["lunch_break_end"])

    return rth_start, lunch_s, lunch_e, rth_end


# ---------------------------------------------------------------------------
# Core validation — all 5 checks in DuckDB
# ---------------------------------------------------------------------------

def _run_validation(
    mbp1_path : str,
    product   : str,
    date_str  : str,
) -> dict:
    """
    Run all 5 invariant checks on a single MBP-1 Parquet file.

    All computation stays inside DuckDB — no Arrow tables materialized
    in Python. Returns a dict with all check results and the verdict.
    """
    cfg       = MARKET_CONFIG[product]
    tick_size = cfg["tick_size_fp"] / 1e9  # real-price tick size (float)
    rth_start_ns, lunch_start_ns, lunch_end_ns, rth_end_ns = _rth_ns_bounds(
        product, date_str
    )

    # RTH continuous trading filter (excludes lunch break and pre/post-open).
    # We add a 5-minute buffer after session open (01:15 → 01:20 UTC) and
    # after lunch end (05:00 → 05:05 UTC) to exclude auction periods.
    auction_buffer_ns = 5 * 60 * 10**9  # 5 minutes in nanoseconds
    rth_continuous_where = f"""
        (
            (ts_recv >= {rth_start_ns + auction_buffer_ns} AND ts_recv < {lunch_start_ns})
            OR
            (ts_recv >= {lunch_end_ns + auction_buffer_ns} AND ts_recv < {rth_end_ns})
        )
    """

    # Full RTH filter (including auction periods at open/lunch)
    rth_all_where = f"""
        (
            (ts_recv >= {rth_start_ns} AND ts_recv < {lunch_start_ns})
            OR
            (ts_recv >= {lunch_end_ns} AND ts_recv < {rth_end_ns})
        )
    """

    con = duckdb.connect()

    # ── Total rows ────────────────────────────────────────────────────────
    n_total = con.execute(
        f"SELECT COUNT(*) FROM '{mbp1_path}'"
    ).fetchone()[0]

    n_rth = con.execute(
        f"SELECT COUNT(*) FROM '{mbp1_path}' WHERE {rth_all_where}"
    ).fetchone()[0]

    n_rth_continuous = con.execute(
        f"SELECT COUNT(*) FROM '{mbp1_path}' WHERE {rth_continuous_where}"
    ).fetchone()[0]

    # ══════════════════════════════════════════════════════════════════════
    # CHECK 1 — No crossed spread (RTH continuous only)
    # ══════════════════════════════════════════════════════════════════════
    n_crossed = con.execute(f"""
        SELECT COUNT(*) FROM '{mbp1_path}'
        WHERE {rth_continuous_where}
          AND bid_px_00 IS NOT NULL
          AND ask_px_00 IS NOT NULL
          AND bid_px_00 >= ask_px_00
    """).fetchone()[0]

    n_both_sides = con.execute(f"""
        SELECT COUNT(*) FROM '{mbp1_path}'
        WHERE {rth_continuous_where}
          AND bid_px_00 IS NOT NULL
          AND ask_px_00 IS NOT NULL
    """).fetchone()[0]

    # ══════════════════════════════════════════════════════════════════════
    # CHECK 2 — Standalone trade prints (diagnostic only)
    # ══════════════════════════════════════════════════════════════════════
    # Ordinary bundled trades emit a CANCEL snapshot at F_LAST. Do not
    # infer that a standalone TRADE executed against the visible order book.
    # Preserve the diagnostic, using canonical ordering within a sequence.
    trade_check = con.execute(f"""
        WITH numbered AS (
            -- Preserve canonical ordering within a sequence.
            SELECT *,
                ROW_NUMBER() OVER (
                    ORDER BY ts_recv, sequence, subsequence
                ) AS rn
            FROM '{mbp1_path}'
            WHERE {rth_continuous_where}
        ),
        lagged AS (
            SELECT
                action,
                price,
                ts_recv,
                LAG(bid_px_00) OVER (ORDER BY rn) AS prev_bid,
                LAG(ask_px_00) OVER (ORDER BY rn) AS prev_ask
            FROM numbered
        )
        SELECT
            COUNT(*)                                              AS n_trades,
            SUM(CASE WHEN prev_bid IS NOT NULL
                      AND prev_ask IS NOT NULL
                      AND (price < prev_bid OR price > prev_ask)
                 THEN 1 ELSE 0 END)                              AS n_outside
        FROM lagged
        WHERE action = 'TRADE'
    """).fetchone()
    n_trades        = trade_check[0]
    n_trade_outside = trade_check[1] or 0

    # ══════════════════════════════════════════════════════════════════════
    # CHECK 3 — Spread in ticks (distribution stats, RTH continuous)
    # ══════════════════════════════════════════════════════════════════════
    spread_stats = con.execute(f"""
        WITH spreads AS (
            SELECT (ask_px_00 - bid_px_00) / {tick_size} AS spread_ticks
            FROM '{mbp1_path}'
            WHERE {rth_continuous_where}
              AND bid_px_00 IS NOT NULL
              AND ask_px_00 IS NOT NULL
        )
        SELECT
            COUNT(*)                                     AS n_spread,
            SUM(CASE WHEN spread_ticks < 1 THEN 1 ELSE 0 END) AS n_locked,
            ROUND(AVG(spread_ticks), 2)                  AS avg_spread,
            ROUND(MEDIAN(spread_ticks), 2)               AS med_spread,
            ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY spread_ticks), 2) AS p95_spread,
            ROUND(PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY spread_ticks), 2) AS p99_spread,
            ROUND(MIN(spread_ticks), 2)                  AS min_spread,
            ROUND(MAX(spread_ticks), 2)                  AS max_spread
        FROM spreads
    """).fetchone()
    n_spread_rows = spread_stats[0]
    n_locked      = spread_stats[1]
    avg_spread    = spread_stats[2]
    med_spread    = spread_stats[3]
    p95_spread    = spread_stats[4]
    p99_spread    = spread_stats[5]
    min_spread    = spread_stats[6]
    max_spread    = spread_stats[7]

    # ══════════════════════════════════════════════════════════════════════
    # CHECK 4 — Size positivity (all rows, not just RTH)
    # ══════════════════════════════════════════════════════════════════════
    size_check = con.execute(f"""
        SELECT
            SUM(CASE WHEN bid_sz_00 < 0 THEN 1 ELSE 0 END) AS n_neg_bid,
            SUM(CASE WHEN ask_sz_00 < 0 THEN 1 ELSE 0 END) AS n_neg_ask
        FROM '{mbp1_path}'
    """).fetchone()
    n_neg_bid = size_check[0]
    n_neg_ask = size_check[1]

    # ══════════════════════════════════════════════════════════════════════
    # CHECK 5 — Book continuity (RTH continuous, non-CLEAR rows)
    # ══════════════════════════════════════════════════════════════════════
    # A side that is non-null at t should remain non-null at t+1 unless
    # a CLEAR event intervenes. Count "null drops": transitions from
    # non-null to null that are NOT preceded by a CLEAR.
    # Use canonical subsequence ordering, as in the standalone print diagnostic.
    null_drop_check = con.execute(f"""
        WITH numbered AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    ORDER BY ts_recv, sequence, subsequence
                ) AS rn
            FROM '{mbp1_path}'
            WHERE {rth_continuous_where}
        ),
        seq AS (
            SELECT
                action,
                bid_px_00,
                ask_px_00,
                LAG(bid_px_00) OVER (ORDER BY rn) AS prev_bid,
                LAG(ask_px_00) OVER (ORDER BY rn) AS prev_ask,
                LAG(action)    OVER (ORDER BY rn) AS prev_action
            FROM numbered
        )
        SELECT
            SUM(CASE WHEN prev_bid IS NOT NULL AND bid_px_00 IS NULL
                      AND prev_action != 'CLEAR' THEN 1 ELSE 0 END) AS bid_null_drops,
            SUM(CASE WHEN prev_ask IS NOT NULL AND ask_px_00 IS NULL
                      AND prev_action != 'CLEAR' THEN 1 ELSE 0 END) AS ask_null_drops
        FROM seq
    """).fetchone()
    bid_null_drops = null_drop_check[0]
    ask_null_drops = null_drop_check[1]

    con.close()

    # ── Compute rates ─────────────────────────────────────────────────────
    def _rate(n: int, total: int) -> float:
        return round(100.0 * n / total, 6) if total > 0 else 0.0

    # A missing trade population is valid, but no quoted RTH coverage is not.
    if n_total == 0 or n_both_sides == 0:
        raise ValueError("No two-sided continuous RTH coverage for invariant validation")

    crossed_rate       = _rate(n_crossed, n_both_sides)
    trade_outside_rate = _rate(n_trade_outside, n_trades)
    locked_rate        = _rate(n_locked, n_spread_rows)
    neg_bid_rate       = _rate(n_neg_bid, n_total)
    neg_ask_rate       = _rate(n_neg_ask, n_total)
    bid_null_drop_rate = _rate(bid_null_drops, n_rth_continuous)
    ask_null_drop_rate = _rate(ask_null_drops, n_rth_continuous)

    # ── Verdict ───────────────────────────────────────────────────────────
    # Classify using unrounded percentages; reporting uses the same statuses.
    # The standalone trade diagnostic is intentionally not a blocking check.
    crossed_pct = 100.0 * n_crossed / n_both_sides if n_both_sides else 0.0
    locked_pct = 100.0 * n_locked / n_spread_rows if n_spread_rows else 0.0
    size_neg_pct = 100.0 * (n_neg_bid + n_neg_ask) / n_total if n_total else 0.0
    null_drop_pct = (
        100.0 * max(bid_null_drops, ask_null_drops) / n_rth_continuous
        if n_rth_continuous else 0.0
    )

    statuses = {
        "crossed": _check_status(crossed_pct, "max_crossed_rate"),
        "locked": _check_status(locked_pct, "max_locked_rate"),
        "size": _check_status(size_neg_pct, "max_size_neg_rate"),
        "continuity": _check_status(null_drop_pct, "max_null_drop_rate"),
    }
    if "FAIL" in statuses.values():
        verdict = "NEEDS_WORK"
    elif "ACCEPTABLE" in statuses.values():
        verdict = "ACCEPTABLE"
    else:
        verdict = "RELIABLE"

    return {
        # Row counts
        "n_total"            : n_total,
        "n_rth"              : n_rth,
        "n_rth_continuous"   : n_rth_continuous,
        # Check 1 — crossed spread
        "n_both_sides"       : n_both_sides,
        "n_crossed"          : n_crossed,
        "crossed_rate"       : crossed_rate,
        # Check 2 — standalone trade prints (diagnostic only)
        "n_trades"           : n_trades,
        "n_trade_outside"    : n_trade_outside,
        "trade_outside_rate" : trade_outside_rate,
        # Check 3 — spread distribution
        "n_spread_rows"      : n_spread_rows,
        "n_locked"           : n_locked,
        "locked_rate"        : locked_rate,
        "avg_spread"         : avg_spread,
        "med_spread"         : med_spread,
        "p95_spread"         : p95_spread,
        "p99_spread"         : p99_spread,
        "min_spread"         : min_spread,
        "max_spread"         : max_spread,
        # Check 4 — size positivity
        "n_neg_bid"          : n_neg_bid,
        "n_neg_ask"          : n_neg_ask,
        "neg_bid_rate"       : neg_bid_rate,
        "neg_ask_rate"       : neg_ask_rate,
        # Check 5 — book continuity
        "bid_null_drops"     : bid_null_drops,
        "ask_null_drops"     : ask_null_drops,
        "bid_null_drop_rate" : bid_null_drop_rate,
        "ask_null_drop_rate" : ask_null_drop_rate,
        # Verdict and per-check statuses share one policy.
        "check_statuses"     : statuses,
        "verdict"            : verdict,
    }

# ---------------------------------------------------------------------------
# Report printing — matches Databento validator formatting style
# ---------------------------------------------------------------------------

def _print_report(
    product  : str,
    contract : str,
    date_str : str,
    v        : dict,
) -> None:
    """Print a formatted validation report for one date."""

    def _format_status(status: str) -> str:
        color = {"PASS": GREEN, "ACCEPTABLE": YELLOW, "FAIL": RED}[status]
        return f"{color}{status}{RESET}"

    verdict_color = GREEN if v["verdict"] == "RELIABLE" else (
        YELLOW if v["verdict"] == "ACCEPTABLE" else RED
    )
    statuses = v["check_statuses"]

    print(f"\n{'=' * 72}")
    print(f"  {BOLD}MBP-1 INVARIANT VALIDATION — {product} {contract} {date_str}{RESET}")
    print(f"{'=' * 72}")
    print(f"  Total rows          : {v['n_total']:>12,}")
    print(f"  RTH rows            : {v['n_rth']:>12,}")
    print(f"  RTH continuous rows : {v['n_rth_continuous']:>12,}")
    print(f"{'─' * 72}")

    # Check 1
    print(f"  {BOLD}Check 1 — Crossed Spread{RESET}          {_format_status(statuses['crossed'])}")
    print(f"    Both sides quoted : {v['n_both_sides']:>12,}")
    print(f"    Crossed (bid≥ask) : {v['n_crossed']:>12,}  ({v['crossed_rate']:.4f}%)")

    # Check 2
    print(f"  {BOLD}Check 2 — Standalone Trade Prints{RESET}  DIAGNOSTIC")
    print(f"    Standalone prints : {v['n_trades']:>12,}")
    print(f"    Outside spread    : {v['n_trade_outside']:>12,}  ({v['trade_outside_rate']:.4f}%)")

    print("    Not a blocking invariant: bundled executions require an MBO-level check.")

    # Check 3
    print(f"  {BOLD}Check 3 — Spread Distribution{RESET}     {_format_status(statuses['locked'])}")
    print(f"    Locked (< 1 tick) : {v['n_locked']:>12,}  ({v['locked_rate']:.4f}%)")
    print(f"    Spread (ticks)    :  avg={v['avg_spread']}  med={v['med_spread']}"
          f"  p95={v['p95_spread']}  p99={v['p99_spread']}")
    print(f"                         min={v['min_spread']}  max={v['max_spread']}")

    # Check 4
    print(f"  {BOLD}Check 4 — Size Positivity{RESET}         {_format_status(statuses['size'])}")
    print(f"    Negative bid_sz   : {v['n_neg_bid']:>12,}  ({v['neg_bid_rate']:.4f}%)")
    print(f"    Negative ask_sz   : {v['n_neg_ask']:>12,}  ({v['neg_ask_rate']:.4f}%)")

    # Check 5
    print(f"  {BOLD}Check 5 — Book Continuity{RESET}         {_format_status(statuses['continuity'])}")
    print(f"    Bid null drops    : {v['bid_null_drops']:>12,}  ({v['bid_null_drop_rate']:.6f}%)")
    print(f"    Ask null drops    : {v['ask_null_drops']:>12,}  ({v['ask_null_drop_rate']:.6f}%)")

    print(f"{'─' * 72}")
    print(f"  {BOLD}VERDICT: {verdict_color}{v['verdict']}{RESET}")
    print(f"{'=' * 72}")


# ---------------------------------------------------------------------------
# Top-level per-date orchestration
# ---------------------------------------------------------------------------

def validate(
    product  : str,
    contract : str,
    date_str : str,
) -> dict:
    """
    Full invariant validation for one HKEX product/contract/date.

    Args:
        product:  product ticker, e.g. "HSI"
        contract: normalized contract name, e.g. "HSIG26"
        date_str: date in YYYYMMDD format

    Returns:
        Result dict with all check metrics and verdict.
    """
    our_path = _our_mbp1_path(product, contract, date_str)

    if not our_path.exists():
        raise FileNotFoundError(
            f"Reconstructed MBP-1 not found: {our_path}\n"
            f"  → Run: python reconstruction/build_mbp1.py "
            f"--product {product} --contract {contract} "
            f"--date {date_str[:4]}-{date_str[4:6]}-{date_str[6:]}"
        )

    log.info("[CHECK] %s %s %s — %s", product, contract, date_str, our_path.name)

    mbp1_str = str(our_path)
    v = _run_validation(mbp1_str, product, date_str)

    _print_report(product, contract, date_str, v)

    return {
        "product"  : product,
        "contract" : contract,
        "date"     : date_str,
        **v,
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Validate reconstructed MBP-1 for HKEX products using "
            "microstructure invariants (no reference feed required)."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  python tests/validation/validate_mbp1_hkex.py \\\n"
            "      --product HSI --contract HSIG26 --date 20260202\n\n"
            "  python tests/validation/validate_mbp1_hkex.py \\\n"
            "      --product HSI --contract HSIG26 \\\n"
            "      --date 20260202 20260203 20260204\n"
        ),
    )
    parser.add_argument(
        "--product", required=True,
        help="Product ticker (e.g. HSI, MHI, HHI, MCH).",
    )
    parser.add_argument(
        "--contract", required=True,
        help="Normalized contract name (e.g. HSIG26).",
    )
    parser.add_argument(
        "--date", required=True, nargs="+",
        help="One or more dates in YYYYMMDD or YYYY-MM-DD format.",
    )
    return parser.parse_args()


def main() -> int:
    args = _parse_args()

    if args.product not in MARKET_CONFIG:
        log.error("Unknown product '%s'. Add it to market_config.py.", args.product)
        return 2

    cfg = MARKET_CONFIG[args.product]
    if cfg.get("exchange") != "HKEX":
        log.error(
            "Product '%s' is not an HKEX product (exchange=%s). "
            "Use validate_mbp1_databento.py for Databento products.",
            args.product, cfg.get("exchange"),
        )
        return 2

    all_results    : list[dict] = []
    any_needs_work  = False
    any_setup_error = False

    for date_str in args.date:
        date_str = date_str.replace("-", "")
        if len(date_str) != 8 or not date_str.isdigit():
            log.error(
                "Invalid date '%s'. Expected YYYYMMDD or YYYY-MM-DD.", date_str
            )
            any_setup_error = True
            continue

        print(f"\n{BOLD}--- {args.product} {args.contract} {date_str} ---{RESET}")
        try:
            result = validate(
                product  = args.product,
                contract = args.contract,
                date_str = date_str,
            )
            all_results.append(result)
            if result["verdict"] == "NEEDS_WORK":
                any_needs_work = True

        except FileNotFoundError as e:
            log.error("[SETUP ERROR]\n%s", e)
            any_setup_error = True
        except Exception as e:
            log.exception(
                "[ERROR] %s %s %s: %s",
                args.product, args.contract, date_str, e,
            )
            any_setup_error = True

    # ── Multi-date summary ────────────────────────────────────────────────
    if len(all_results) > 1:
        print(f"\n{'=' * 72}")
        print(f"  {BOLD}SUMMARY — {args.product} {args.contract}{RESET}")
        print(f"{'=' * 72}")
        print(f"  {'Date':<10}  {'crossed':>8}  {'trade%':>8}  {'neg_sz':>8}  verdict")
        print(f"  {'─'*10}  {'─'*8}  {'─'*8}  {'─'*8}  {'─'*10}")
        for r in all_results:
            color = GREEN if r["verdict"] == "RELIABLE" else (
                YELLOW if r["verdict"] == "ACCEPTABLE" else RED
            )
            n_neg = r["n_neg_bid"] + r["n_neg_ask"]
            print(
                f"  {r['date']:<10}  "
                f"{r['n_crossed']:>8,}  "
                f"{r['trade_outside_rate']:>7.3f}%  "
                f"{n_neg:>8,}  "
                f"{color}{r['verdict']}{RESET}"
            )
        print(f"{'=' * 72}")

    # ── Exit codes — consistent with validate_mbp1_databento.py ──────────
    if any_setup_error:
        return 2
    if any_needs_work:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())