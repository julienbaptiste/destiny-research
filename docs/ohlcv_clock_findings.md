# RD.3.C.4 — Empirical clock findings (observed corpus, 2026-12-03)

This is a research baseline, not a new normative OHLCV release policy.
Retain the operator's original rd3c_clock_audit.json outside Git. A future
research notebook should read that JSON (and subsequent comparable audit
reports), reproduce the tables/plots below, and analyze event-time versus
causal replay without rewriting historical bars.

## Evidence and scope

Operator reports candidate preflight passed. Reviewed C.4 JSON PASS,
Research commit 20a7f410006c2eeb1c57b7d0b511ed716ac137b1, clean checkout,
DuckDB 1.4.4, PyArrow 23.0.1. Full observed corpus: 7,920 tapes, 219 contracts,
24,388,602 prints, 591,267,337 source bytes. 152.303393 s wall time including
10.869261 s discovery; peak RSS 1,615,306,752 bytes. Manifest digest
d1ba22b322f5b84a9a550c8fb59894348d80ffc6358cfa3ae7ef19a68a840478;
full revision digest (including mtime)
b1db41df9fbaa1eb610d214f4dd3ee1ed04a3833180b88718795489050617544.

All prints eligible under OHLCV V1. Zero undefined-price, zero-size or snapshot
exclusions. Exact total volume 62,380,470 contracts. Databento 19,951,108
prints / 55,810,921 volume; 158 prints / 401 volume have receive before event
and are eligible but unreliable for capture timing. Reliable denominator
19,950,950 prints / 55,810,520 volume. HKEX 4,437,494 prints / 6,569,549
volume, all unreliable for capture timing by contract. No zero event/receive
timestamps or bad-receive flags observed.

## Clock distributions

Discrete pooled empirical order statistics in milliseconds. Databento:
eligible reliable receive minus event; HKEX: eligible nonzero SendTime minus
represented event (descriptive, not comparable as capture latency).

| Product/provider | P50 | P90 | P99 | P99.9 | Max |
|---|---:|---:|---:|---:|---:|
| ES | 0.251023 | 0.449764 | 1.335346 | 3.551635 | 86.840882 |
| FDAX | 0.042376 | 0.128818 | 0.343403 | 1.300527 | 162.620103 |
| FESX | 0.064742 | 0.212393 | 0.521524 | 7.170474 | 619.461528 |
| FSMI | 0.036050 | 0.062198 | 0.207296 | 2.106136 | 131.431594 |
| NIY | 0.264054 | 1.512144 | 11.020580 | 42.188525 | 1725.245330 |
| NKD | 0.321181 | 2.202655 | 16.223612 | 54.846245 | 1725.394020 |
| Databento pooled | 0.243417 | 0.559916 | 4.856886 | 24.912752 | 1725.394020 |
| HHI | 5 | 9 | 11 | 21 | 261 |
| HSI | 5 | 9 | 11 | 20 | 260 |
| MCH | 5 | 9 | 12 | 27 | 78 |
| MHI | 5 | 9 | 10 | 33 | 462 |
| HKEX pooled | 5 | 9 | 10 | 24 | 462 |

NIY/NKD have the longest tails; product differences are not a pure venue
latency benchmark. HKEX: all prints have N_COARSE_TS; 350,951 equal-clock
prints (7.91%); no negative differences. The tape cannot distinguish an
actual TradeTime from fallback to SendTime, so zero difference is not proof
of zero latency.

## Capture-lateness sensitivity (Databento only)

Late iff receive >= bar end + grace. Numerators below are exact, and print/
volume rates use reliable populations. Affected-bar counts are distinct
contract/bucket keys. Unreliable clocks are not evidence of timely arrival.

| Grace | 1s prints | 1s volume | 1s bars | 1m prints | 1m volume | 1m bars |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 9009 | 117924 | 5899 | 171 | 2763 | 114 |
| 100 us | 7370 | 113559 | 4851 | 149 | 2693 | 100 |
| 1 ms | 3147 | 99417 | 2038 | 51 | 2400 | 32 |
| 10 ms | 1052 | 75490 | 611 | 15 | 2346 | 10 |
| 100 ms | 163 | 2991 | 111 | 3 | 3 | 2 |
| 1 s | 23 | 30 | 19 | 0 | 0 | 0 |

No observed reliable late prints at 1d at any tested grace. At zero grace,
1s affected bars = 5,899 / 4,799,148 (0.12292%), late prints = 0.04516%,
late volume = 0.21129%. 1m late prints = 0.00086%, affected bars = 0.01391%
and late volume = 0.00495%. Unlike the canary panel, full corpus has 1m
late prints. FESX contributes 93,947 of 117,924 late 1s volume (79.67%)
from 364 prints: count-based rates alone understate impact on size-weighted
features. At 100ms, 1s late volume falls by 97.46%; 1s grace still leaves
23 prints. No fixed grace period is selected from these observations.

## Independent production expectations

At frozen source revisions, 7,920 UTC keys, 23,760 physical OHLCV partitions
for 1s/1m/1d; 16,863 empty partitions. No cross-label or multi-source
dependency observed in this corpus (C.1/C.2), but multi-source behavior
remains normative and synthetically tested.

| Interval | Databento bars | HKEX bars | Total |
|---|---:|---:|---:|
| 1s | 4799148 | 1236613 | 6035761 |
| 1m | 819442 | 87517 | 906959 |
| 1d | 2009 | 290 | 2299 |
| Total | 5620599 | 1324420 | 6945019 |

These are expected row counts from tapes, not a qualification of unbuilt
historical outputs. RD.3.D must reconcile them and exact population/volume
and lineage evidence against actual materialization.

## Research/Trading separation and future notebook

Keep sparse final event-time OHLCV in Research. For a bar whose receive
clocks are all usable, max(ts_end, max_ts_recv) is a necessary observed
lower bound on availability of the final bar, not a live publication
timestamp or sufficient release policy. For HKEX there is no verified
capture-reception clock. Trading must explicitly model replay/release,
transport and processing delay, unreliable clocks, and late updates; do not
make final bars visible at their start or assume ts_end alone establishes
causality. A fixed grace does not authorize exposing a final bar containing
prints later than the cutoff. Future notebook: pooled quantile/tail plots,
cutoff curves by count/volume/affected bars, per-product and contract
concentration, effects on VWAP/volume imbalance and candidate strategy
sensitivity. Preserve provider-specific semantics, corpus revisions and
denominators; no look-ahead or live latency guarantee.
