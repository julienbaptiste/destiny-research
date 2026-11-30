"""Instrument registry and non-temporal market constants.

Exchange session profiles live in ingestion.sessions. Research observation
profiles live in ingestion.research_windows. The registry associates products
with those profiles; it does not duplicate their clocks or DST rules.

To add a product, declare its instrument metadata, session profile and allowed
Research windows here; add new profiles only for new market conventions.
Provider symbol resolution and fixtures still require review.
"""
from __future__ import annotations

# ── Flag bitmasks (Databento MBO — shared across CME and EUREX) ───────────────
# flags column is UTINYINT (uint8) in normalized Parquet.
F_LAST        = 0x80  # last record in a multi-message atomic event group
F_TOB         = 0x40  # top-of-book synthetic message (order_id=0)
F_SNAPSHOT    = 0x20  # recovery/snapshot block at CME session open
F_MBP         = 0x10  # aggregated price level (not present in MBO feed)
F_BAD_TS_RECV = 0x08  # ts_recv unreliable (clock drift or packet reorder)
F_BAD_TS      = 0x04  # ts_event unreliable (exchange clock issue)

# ── Sentinel values (Databento / CME MDP3) ────────────────────────────────────
INT64_MAX  = 9_223_372_036_854_775_807   # sentinel price for market/stop orders
UINT64_MAX = 18_446_744_073_709_551_615  # sentinel for missing order_id

# ── Unified product configuration ─────────────────────────────────────────────
# Required keys for all products:
#   tick_size_fp      int   — tick size in Databento fixed-point (price_fp / 1e9 = points)
#   price_floor_fp    int   — minimum plausible outright price in fixed-point (sanity check)
#   point_value       float — contract value per index point (in product currency)
#   currency          str   — ISO 4217 currency code
#   exchange          str   — exchange identifier (CME, EUREX, HKEX)
#   provider          str   — data provider (databento, HKEX)
#   local_tz          str   — IANA timezone for display (not used for filtering)
#   session_profile   str   — reusable exchange schedule profile
#   research_windows  tuple — allowed named observation profiles
# Optional keys:
#   needs_warmup        bool  — reconstruction hint, not a calendar or filter
#   crossed_threshold   int   — max acceptable crossed-book events/day before alert
#                               (NKD: structurally thin, crossed books are normal)
#   description         str   — human-readable label
#   product_url         str   — official exchange contract specs URL

MARKET_CONFIG: dict[str, dict] = {

    # ── CME Globex ────────────────────────────────────────────────────────────

    "ES": {
        "session_profile":      "CME_EQUITY",
        "research_windows":     ("us",),
        # E-mini S&P 500 Future — CME Globex
        # https://www.cmegroup.com/markets/equities/sp/e-mini-sandp500.contractSpecs.html
        "tick_size_fp":         250_000_000,        # 0.25 pt * 1e9
        "price_floor_fp":       500_000_000_000,    # 500 pts * 1e9
        "point_value":          50.0,               # $50 per index point
        "currency":             "USD",
        "exchange":             "CME",
        "provider":             "databento",
        "local_tz":             "America/New_York",
        "description":          "E-mini S&P 500 Future (CME Globex)",
        "product_url":          "https://www.cmegroup.com/markets/equities/sp/e-mini-sandp500.contractSpecs.html",
        # Reconstruction: no warmup needed, CME F_SNAPSHOT seeds the book at open
        "needs_warmup":         False,
    },

    "NIY": {
        "session_profile":      "CME_EQUITY",
        "research_windows":     ("asia", "us"),
        # Nikkei 225 Future (JPY-denominated) — CME Globex
        # https://www.cmegroup.com/markets/equities/international-indices/nikkei-225-yen.contractSpecs.html
        #
        "tick_size_fp":         5_000_000_000,      # 5 pts * 1e9
        "price_floor_fp":       5_000_000_000_000,  # 5000 pts * 1e9
        "point_value":          500.0,              # ¥500 per index point
        "currency":             "JPY",
        "exchange":             "CME",
        "provider":             "databento",
        "local_tz":             "Asia/Tokyo",
        "description":          "Nikkei 225 Future JPY (CME Globex)",
        "product_url":          "https://www.cmegroup.com/markets/equities/international-indices/nikkei-225-yen.contractSpecs.html",
        # Reconstruction hint retained; independent of observation windows.
        "needs_warmup":         True,
        "crossed_threshold":    150_000,            # alert if crossed books > 150K/day
    },

    "NKD": {
        "session_profile":      "CME_EQUITY",
        "research_windows":     ("asia", "us"),
        # Nikkei 225 Future (USD-denominated) — CME Globex
        # https://www.cmegroup.com/markets/equities/international-indices/nikkei-225-dollar.contractSpecs.html
        #
        # Same underlying and RTH as NIY — different currency denomination.
        # Structurally thin (~500 trades/day). Crossed books are a known market
        # property of this USD-denominated contract, not a reconstruction bug.
        # See CONTEXT.md section 3 for microstructure notes.
        "tick_size_fp":         5_000_000_000,      # 5 pts * 1e9
        "price_floor_fp":       5_000_000_000_000,  # 5000 pts * 1e9
        "point_value":          5.0,                # $5 per index point
        "currency":             "USD",
        "exchange":             "CME",
        "provider":             "databento",
        "local_tz":             "Asia/Tokyo",
        "description":          "Nikkei 225 Future USD (CME Globex)",
        "product_url":          "https://www.cmegroup.com/markets/equities/international-indices/nikkei-225-dollar.contractSpecs.html",
        # Reconstruction: warmup required (same Itayose rationale as NIY)
        "needs_warmup":         True,
        # NKD crossed books are structural — threshold set high to avoid noise alerts
        "crossed_threshold":    10_000,
    },

    # ── EUREX ─────────────────────────────────────────────────────────────────

    "FDAX": {
        "session_profile":      "EUREX_EXTENDED",
        "research_windows":     ("europe",),
        # DAX Future — Eurex EOBI
        # https://www.eurex.com/ex-en/markets/idx/dax/DAX-Futures-139902
        "tick_size_fp":         500_000_000,        # 0.5 pt * 1e9
        "price_floor_fp":       1_000_000_000_000,  # 1000 pt * 1e9
        "point_value":          25.0,               # €25 per index point
        "currency":             "EUR",
        "exchange":             "EUREX",
        "provider":             "databento",
        "local_tz":             "Europe/Berlin",
        "description":          "DAX Future (Eurex EOBI)",
        "product_url":          "https://www.eurex.com/ex-en/markets/idx/dax/DAX-Futures-139902",
        # Reconstruction: no warmup needed for MBP-1 RTH
        # (GTC orphan CANCELs ~1000/day on front month — tolerated, see CONTEXT.md §14)
        "needs_warmup":         False,
    },

    "FESX": {
        "session_profile":      "EUREX_EXTENDED",
        "research_windows":     ("europe",),
        # Euro Stoxx 50 Future — Eurex EOBI
        # https://www.eurex.com/ex-en/markets/idx/stx/euro-stoxx-50-derivatives/products/EURO-STOXX-50-Index-Futures-160088
        "tick_size_fp":         1_000_000_000,      # 1 pt * 1e9
        "price_floor_fp":       1_000_000_000_000,  # 1000 pt * 1e9
        "point_value":          10.0,               # €10 per index point
        "currency":             "EUR",
        "exchange":             "EUREX",
        "provider":             "databento",
        "local_tz":             "Europe/Berlin",
        "description":          "Euro Stoxx 50 Future (Eurex EOBI)",
        "product_url":          "https://www.eurex.com/ex-en/markets/idx/stx/euro-stoxx-50-derivatives/products/EURO-STOXX-50-Index-Futures-160088",
        "needs_warmup":         False,
    },

    "FSMI": {
        "session_profile":      "EUREX_STANDARD",
        "research_windows":     ("europe",),
        # SMI Future — Eurex EOBI
        # https://www.eurex.com/ex-en/markets/idx/country/six/SMI-Futures-952762
        # Note: FSMI opens later than FDAX/FESX — follows SIX Exchange hours.
        "tick_size_fp":         1_000_000_000,      # 1 pt * 1e9
        "price_floor_fp":       1_000_000_000_000,  # 1000 pt * 1e9
        "point_value":          10.0,               # CHF10 per index point
        "currency":             "CHF",
        "exchange":             "EUREX",
        "provider":             "databento",
        "local_tz":             "Europe/Zurich",
        "description":          "SMI Future (Eurex EOBI)",
        "product_url":          "https://www.eurex.com/ex-en/markets/idx/country/six/SMI-Futures-952762",
        "needs_warmup":         False,
    },

    # ── HKEX ──────────────────────────────────────────────────────────────────

    "HSI": {
        "session_profile":      "HKEX_INDEX",
        "research_windows":     ("day",),
        # Hang Seng Index Future — HKEX
        # OTR ~580:1 (outlier — see CONTEXT.md §3 microstructure notes)
        "tick_size_fp":         1_000_000_000,      # 1 pt * 1e9 — confirmed (NumberOfDecimalsPrice=0, validated 2026-02-03)
        "price_floor_fp":       5_000_000_000_000,  # 5000 pt * 1e9
        "point_value":          50.0,               # HKD50 per index point
        "currency":             "HKD",
        "exchange":             "HKEX",
        "provider":             "HKEX",
        "local_tz":             "Asia/Hong_Kong",
        "description":          "Hang Seng Index Future (HKEX)",
        "product_url":          "https://www.hkex.com.hk/Products/Listed-Derivatives/Equity-Index/Hang-Seng-Index-(HSI)/Hang-Seng-Index-Futures?sc_lang=en#&product=HSI",
        "needs_warmup":         False,
    },

    "MHI": {
        "session_profile":      "HKEX_INDEX",
        "research_windows":     ("day",),
        # Mini Hang Seng Index Future — HKEX
        # Same underlying as HSI, contract size 1/5 (HKD10/pt vs HKD50/pt)
        # Higher retail participation expected — OTR and cancel_rate likely differ
        "tick_size_fp":         1_000_000_000,      # 1 pt * 1e9 — confirmed (NumberOfDecimalsPrice=0, validated 2026-02-03)
        "price_floor_fp":       5_000_000_000_000,
        "point_value":          10.0,               # HKD10 per index point
        "currency":             "HKD",
        "exchange":             "HKEX",
        "provider":             "HKEX",
        "local_tz":             "Asia/Hong_Kong",
        "description":          "Mini Hang Seng Index Future (HKEX)",
        "product_url":          "https://www.hkex.com.hk/Products/Listed-Derivatives/Equity-Index/Hang-Seng-Index-(HSI)/Mini-Hang-Seng-Index-Futures?sc_lang=en",
        "needs_warmup":         False,
    },

    "HHI": {
        "session_profile":      "HKEX_INDEX",
        "research_windows":     ("day",),
        # H-shares China Enterprises Index Future — HKEX
        # Pure play China exposure via H-shares. Less liquid than HSI.
        # Fragmentation HHI/MCH likely more pronounced than HSI/MHI (see CONTEXT.md §3)
        "tick_size_fp":         1_000_000_000,      # 1 pt * 1e9 — confirmed (NumberOfDecimalsPrice=0, validated 2026-02-03)
        "price_floor_fp":       1_000_000_000_000,  # 1000 pt * 1e9
        "point_value":          50.0,               # HKD50 per index point
        "currency":             "HKD",
        "exchange":             "HKEX",
        "provider":             "HKEX",
        "local_tz":             "Asia/Hong_Kong",
        "description":          "H-shares China Enterprises Index Future (HKEX)",
        "product_url":          "https://www.hkex.com.hk/Products/Listed-Derivatives/Equity-Index/Hang-Seng-China-Enterprises-Index/Hang-Seng-China-Enterprises-Index-Futures?sc_lang=en#&product=HHI",
        "needs_warmup":         False,
    },

    "MCH": {
        "session_profile":      "HKEX_INDEX",
        "research_windows":     ("day",),
        # Mini H-shares China Enterprises Index Future — HKEX
        # Same underlying as HHI, contract size 1/5 (HKD10/pt vs HKD50/pt)
        "tick_size_fp":         1_000_000_000,      # 1 pt * 1e9 — confirmed (NumberOfDecimalsPrice=0, validated 2026-02-03)
        "price_floor_fp":       1_000_000_000_000,
        "point_value":          10.0,               # HKD10 per index point
        "currency":             "HKD",
        "exchange":             "HKEX",
        "provider":             "HKEX",
        "local_tz":             "Asia/Hong_Kong",
        "description":          "Mini H-shares China Enterprises Index Future (HKEX)",
        "product_url":          "https://www.hkex.com.hk/Products/Listed-Derivatives/Equity-Index/Hang-Seng-China-Enterprises-Index/Mini-H-shares-Index-Futures?sc_lang=en#&product=MCH",
        "needs_warmup":         False,
    },
}

# Convenience list — auto-derived, no need to maintain separately
AVAILABLE_PRODUCTS: list[str] = list(MARKET_CONFIG.keys())

# Grouped by exchange — useful for batch operations
PRODUCTS_CME:   list[str] = [p for p, c in MARKET_CONFIG.items() if c["exchange"] == "CME"]
PRODUCTS_EUREX: list[str] = [p for p, c in MARKET_CONFIG.items() if c["exchange"] == "EUREX"]
PRODUCTS_HKEX:  list[str] = [p for p, c in MARKET_CONFIG.items() if c["exchange"] == "HKEX"]


def print_config(product: str) -> None:
    """Print instrument specifications and profile names, without schedule guesses."""
    if product not in MARKET_CONFIG:
        raise ValueError(f"Unknown product: {product}")
    for key, value in MARKET_CONFIG[product].items():
        print(f"{key:20s}: {value}")


if __name__ == "__main__":
    for product in AVAILABLE_PRODUCTS:
        print(f"\n{product}")
        print_config(product)
