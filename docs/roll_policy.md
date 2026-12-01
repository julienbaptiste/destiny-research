# Causal contract selection — R0.5

Policy: `r0.5.lagged_liquidity.v1`. Candidate; local preflight and historical
comparison pending. This is a research contract selection rule, not a
continuous futures price adjustment or a simulated roll execution.

## Public API

```python
import DestinyResearch as dr

# Default: lot volume in the previous corresponding Research window.
dr.get_front_contract("NIY", "2025-06-17", window="asia")
# Alternative activity measure; same prior-window cutoff.
dr.get_front_contract("NIY", "2025-06-17", window="asia", metric="n_trades")
# Select for Asia using the previous full exchange session as reference.
dr.get_front_contract("NIY", "2025-06-17", window="asia", reference="exchange")
# Select for the full exchange session.
dr.get_front_contract("NIY", "2025-06-17", window="exchange")

schedule = dr.get_roll_schedule("NIY", "2025-06-16", "2025-06-20", window="asia")
# Descriptive aggregate only, NOT a causal selection for the same date.
liquidity = dr.get_contract_liquidity("NIY", "2025-06-16", window="asia")
```

All date parameters in these three functions refer to **scheduled trading
dates**, unlike physical dates in read/scan/contracts/dates. One named
Research window is inferred if there is exactly one configured window; NIY
and NKD require an explicit choice. `window="exchange"` targets all scheduled
continuous intervals; `reference="exchange"` changes the reference without
changing the target. Named windows are intersected with the product calendar,
not extended to fill additional exchange hours. The HKEX half-day Research
window still stops at noon; full exchange reference includes the scheduled
12:00–12:30 period. See [R0.4](temporal_contract.md).

## Baseline

- Freeze the decision at the first scheduled instant of the target window.
  The reference is the immediately preceding scheduled trading date with a
  nonempty corresponding interval. Skip known closures only; never skip
  unknown calendar dates, unavailable reference files or zero liquidity.
- Only reference physical partitions are discovered. Databento uses UTC
  receive-date labels; HKEX uses local opening civil dates, including the
  previous business day's incoming T+1. Use exact half-open integer
  `ts_recv` predicates, including when a reference file also contains
  events in the target session. A physical file need not stop at the reference
  cutoff.
- Only canonical outright TRADE observations are counted; no calendar
  spreads, FILL, CANCEL or snapshots. Exclude F_SNAPSHOT and F_BAD_TS_RECV
  as a conservative reference-clock eligibility convention. This is not a
  new universal trade-tape eligibility rule; it does not certify exchange
  reported volume or unique matches. No global MBO sort.
- Aggregate both metrics in the same scan: volume = sum(size) in lots,
  n_trades = count of eligible canonical TRADE rows. Zero activity is not a
  positive ranking candidate. The selected metric alone determines ranking.
- Observed candidates must have positive reference liquidity, be outright,
  and pass a conservative expiry guard. Require consistent sets of outright
  physical labels across the reference intervals. Missing or partial files
  cannot be treated as zero observations. No target-file discovery, fallback
  contract selection, or eligibility check based on target trades.
- Tie: earlier maturity, then lexical symbol. Canonical two-digit year
  decoded as 2000–2099 for the current corpus, not legacy decade arithmetic.
- No hysteresis, smoothing, mandatory forward roll or incumbency tie rule.
  Independent argmax can go backward; this is intentional so oscillation
  can be measured before introducing a policy parameter.
- Entire known expiry day excluded conservatively so the selected contract
  is not scheduled to expire within the target window. For NIY/NKD current
  corpus, use the ordinary Thursday before second Friday rule; HKEX Feb 2026
  expiry is Feb 26. Past maturity months excluded. Unexpected current-month
  contracts without reviewed rule fail. This is not a universal expiry
  calendar. The guard can roll earlier than an intraday expiry-aware policy.
  Source: [CME Nikkei fact card](https://www.cmegroup.com/trading/equity-index/files/usd-japan-fact-card.pdf),
  [CME Nikkei quarterly expiry convention](https://www.cmegroup.com/articles/2024/equity-trading-opportunities-in-nikkei-225-futures-at-cme-group.html),
  [HKEX published expiry table](https://www.hkex.com.hk/services/trading/derivatives/overview/trading-calendar-and-holiday-schedule?sc_lang=en).
- Prior observed positive activity does not prove complete listing/acquisition,
  target contract status, exceptional expiry overrides or atomic-group
  availability. Those require point-in-time instrument/coverage metadata and
  RD.1 rules. Candidate policy assumes immutable reference partition
  inventory and available reference records at target start; computation and
  publication lag modeled as zero. No claim of live executable latency.
  Reference rows with receive timestamps at/after the cutoff are excluded.

## Returned evidence

`get_roll_schedule` returns Arrow rows for all requested civil dates.
Selected rows include both metrics, reference date/end, decision/effective
UTC ns, calendar and policy version. Closed rows are explicit. Unknown
calendar/coverage/eligibility or zero positive liquidity yields unavailable
with reason, not a guessed symbol. `is_roll` is null for first selected row
or after unavailable dates; known closures do not reset comparison. A new
range starts with null (no implicit pre-range incumbent). Data IO/schema
errors propagate rather than being swallowed. Single-date selector raises
if unavailable or closed. Reading a selected target contract with missing
data must raise or record a gap, never reselect with realized target data.

## Resource policy and tests

DuckDB projects action/size/ts_recv/flags, one contract at a time, memory
limit 2 GB and two threads. No full MBO materialization, only tiny Arrow
aggregate and schedule outputs. These are execution settings, not a hard
process RSS guarantee. Independent aggregate and rank functions allow
testing policies separately; no persistent liquidity cache yet, so repeated
public schedule calls with different metrics rescan references. Trades Only
can become a more efficient source in a future version.

Run `python -m pytest tests/normative/test_roll.py -v` and the candidate
preflight. The tests cover metrics, exact bounds, excluded flags/actions,
spreads, future target mutations, shared HKEX reference/target files,
weekday/holiday lookback, missing data, ties and backward rolls, expiry
guard and Asia/US windows.

The [diagnostic notebook](../notebooks/tests/causal_roll_policy.ipynb)
compares the new selection to a same-day physical print-count oracle similar
to legacy. It deliberately does not implement legacy broken expiry fallback
or nondeterministic ties. It is not a strategy performance estimate. No
historical notebooks are migrated. VPIN callers use causal selections and
scheduled target intervals, but the VPIN methodology (classification,
bucket sizing, rolling continuity and memory) remains unqualified under
R0.5A/R0.9. No change to canonical MBO or MBP-1 files.
