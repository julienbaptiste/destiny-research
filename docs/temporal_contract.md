# Temporal contract — R0.4

Status: calendar candidate, pending local preflight and final checks.
Version: `r0.4.calendar.2026-11-30.v1`.

## Independent temporal concepts

- **Physical partition date**: provider source-file label, preserved in the Parquet layout. It is not necessarily a UTC day or exchange trade date. `dr.dates()`, `dr.read(date=...)` and `start/end` refer to these labels (inclusive range).
- **Scheduled trading date**: exchange product schedule. `ingestion.calendars.historical_calendar(product)` builds a versioned `SessionCalendar`. `calendar_scope(product)` exposes its date range, provenance, coverage level and unresolved dates. Known closures are empty tuples; missing dates raise KeyError. Reverse lookup returning None does not distinguish an uncovered date from a closed interval.
- **Research observation window**: named civil-date filter (`ingestion.research_windows`), independent of market status. `window=` intersects the selected physical files with the observation windows; it does not promise complete trading-date coverage or automatically intersect the exchange calendar.
- **Clock**: preserve both uint64 nanosecond clocks; use integer half-open intervals `[start_ns,end_ns)`. Readers default to the canonical receive-clock field `ts_recv`; filtering is not a replay-order guarantee. Absolute-bound reads with no partition restrictions examine available files for that contract. Never sort raw MBO globally by event time to replay a book.

## Scheduled calendar coverage

| Product | Inclusive trading-date scope | Qualification |
|---|---|---|
| ES | Oct 2025 | Ordinary Globex template; no contract-specific or actual-status qualification |
| NIY/NKD | Jan 2025 – Feb 27, 2026 | Ordinary Globex template; explicitly omitted holiday-related dates |
| FDAX/FESX/FSMI | May 2025 | Published 2025 product calendar; May 1 closed, May 29 FSMI closed |
| HSI/MHI/HHI/MCH | Feb 1 – Mar 2, 2026 | Published product schedule; Feb 16 half day, Feb 17–19 closed |

The HKEX scope includes the January 30 evening assigned to February 2, and February 27 evening assigned to March 2. Those extra calendar intervals do not assert local historical data coverage. T+1 is assigned to the next business day, not the next civil date. A half day has no outgoing evening session; February 16 nevertheless has the incoming Friday evening. Ordinary local daytime intervals are 09:15–12:00 and 13:00–16:30; February 16 daytime is 09:15–12:30. AHT in February 2026 starts at 17:15 and ends at 03:00 the following civil day.

CME official regular hours establish the 17:00 CT previous-day open and 16:00 CT close. The 2025 MEP holiday calendar identifies exceptional periods, but is not a trading-hours table; the 2026 holiday overview also does not establish historical per-product bounds. A conservative explicit list omits holiday dates and nearby business dates from the NIY/NKD calendar. No inferred early closes or assumed closed weekdays. November 28, 2025 is included in the unresolved period. This is **partial** historical coverage, not a fully qualified holiday calendar. All remaining dates use the published ordinary template, not proof of actual market status.

The product schedule is not an instrument calendar. E.g. HKEX February spot futures expire February 26 and close at 16:00 local with no outgoing AHT; Eurex maturing contracts have earlier termination times (FDAX 13:00, FESX 12:00, FSMI 09:00). Listing, exact expiry and spread-leg availability rules are not implemented here. CME expiry and holiday trade-date labels require instrument/schedule evidence; do not use this product-level calendar as a contract roll rule. Auction execution, trade-reporting periods, halts, exceptional weather or outages are not encoded.

## Reading the data

```python
import DestinyResearch as dr
from datetime import date
from ingestion.calendars import calendar_scope, historical_calendar

dr.help()
scope = calendar_scope("HSI")
calendar = historical_calendar("HSI")
intervals = calendar.session_intervals(date(2026, 2, 16))

# An explicit observation filter, not an exchange-calendar lookup.
table = dr.read("mbo", "HSIG26", date="2026-02-16", window="day",
                columns=["ts_recv", "action", "price", "size"])

# Stream a physical partition without loading all columns.
with dr.scan("mbp1", "HSIG26", date="2026-02-03", batch_size=100_000) as reader:
    for batch in reader:
        # Process each bounded batch.
        pass
```

The nominal HKEX `day` Research window still ends the morning at 12:00 even on February 16. A complete scheduled half-day query must use the calendar intervals, not that named filter. For multi-interval session reads, pass each absolute interval to the reader separately and preserve source ordering as required; avoid implicit global sorts. `read` materializes, `scan` limits readahead and batch size, neither constitutes a hard RAM cap.

## Snapshot and event eligibility

Databento historical MBO snapshots are state initialization, not organic order flow. Preserve CLEAR and ADD records, flags, sequence/subsequence and F_LAST event atomicity. A complete snapshot can seed a partition without the preceding day's book; a partial snapshot is not a valid book until the event boundary. Do not assume strategy positions, orders or rolling features are reset by a snapshot. F_BAD_TS_RECV marks an unreliable receive clock (including synthetic snapshots); F_MAYBE_BAD_BOOK (0x04) is a book-quality indication, not an event-timestamp flag. HKEX timestamp normalization and clock provenance differ from Databento; do not infer feed latency from the canonical columns without an explicit clock-quality policy.

A session boundary is not a universal trade eligibility rule. HKEX auction prints may occur before continuous trading, and reported trades may occur after a close. Trades Only must preserve eligible canonical TRADE records without blanket continuous-session clipping; exact eligibility and OHLCV availability are RD.1 decisions.

## Qualification checklist (local)

1. Run `python -m pytest tests/normative/test_calendars.py -v` and `python tests/safety_net/run_candidate_preflight.py`.
2. Run the existing API notebook `notebooks/tests/destiny_research_api.ipynb` if desired; the reader has not changed in this candidate.
3. Run `python tests/safety_net/qualify_r0_4.py --output data/audits/r0_4_final.json` on the existing corpus. It verifies all 12 corrected fingerprints (physical SHA fast path; streaming semantic fallback) and counts actions in every FSMI MBO partition of May 29, 2025. The published calendar marks that product closed even though a physical partition date exists. Nonzero TRADE counts require investigation; no files is inconclusive.
4. Preserve existing corrected goldens. No canonical normalization or reconstruction code changed in R0.4; never refreeze the references merely to make the check pass.
5. Record local test results and outstanding CME holiday/contract-level gaps before closing the milestone.

## Sources (reviewed 2026-11-30)

- CME [Nikkei regular hours](https://www.cmegroup.com/education/lessons/nikkei-product-overview), [US equity index hours](https://www.cmegroup.com/markets/equities/sp-500-and-nasdaq-100-futures.html), [2025 MEP holiday calendar (not a trading-hours schedule)](https://www.cmegroup.com/globex/files/2025-mep-holiday-calendar.pdf), [2026 holiday overview](https://www.cmegroup.com/trading-hours.html), [January 9, 2025 mourning-day notice](https://www.cmegroup.com/media-room/press-releases/2025/12/30/cme_group_announcestradinghoursforusnationaldayofmourningtohonor.html).
- [Eurex 2025 trading calendar](https://www.eurex.com/resource/blob/4242284/1c8da6dc2702d508ee2a4740654ea77d/data/tradingcalendar_2025_en.pdf), including product hours, footnote 8 and country-specific closures.
- HKEX [holiday calendar](https://www.hkex.com.hk/services/trading/derivatives/overview/trading-calendar-and-holiday-schedule?sc_lang=en), [half-day circular MO/DT/264/25](https://www.hkex.com.hk/-/media/HKEX-Market/Services/Circulars-and-Notices/Participant-and-Members-Circulars/SEHK/2025/MO_DT_264_25_e.pdf), [AHT clearing FAQ](https://www.hkex.com.hk/Global/Exchange/FAQ/Derivatives-Market?sc_lang=en), [AHT rule change](https://www.hkex.com.hk/Services/Trading/Derivatives/Overview/Trading-Mechanism/After-Hours-Trading?sc_lang=en), [product trading hours](https://www.hkex.com.hk/Services/Trading-hours-and-Severe-Weather-Arrangements/Trading-Hours/Derivatives-Market?sc_lang=en).
- Databento [MBO snapshots](https://databento.com/docs/conventions/mbo-snapshot), [common fields and flags](https://databento.com/docs/conventions/common-fields-enums-types).

Research windows and scheduled intervals must not be used as evidence of actual market state or acquisition completeness.
