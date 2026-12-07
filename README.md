# Destiny Research

**Comparative Microstructure Study — Short-Term Alpha Persistence Across Liquidity Regimes**

A systematic research project analyzing order flow dynamics, alpha decay, and microstructure
structure across equity index futures markets in the US, Europe, and Asia. Built from raw
tick data, from binary feed parsing to validated limit order book reconstruction to
feature engineering.

---

## Research Question

> *How does short-term alpha persist across different liquidity regimes in equity index futures,
> and what microstructure features best characterize these regimes?*

The project compares 10 products across three geographic zones and three liquidity tiers,
with a particular focus on Asian markets where institutional-grade tick data pipelines are
rare in the public domain.

---

## Universe

| Ticker | Product | Zone | Exchange | Source | Timestamp |
|--------|---------|------|----------|--------|-----------|
| ES | E-mini S&P 500 Future | US | CME | Databento | Nanosecond |
| FDAX | DAX Future | Europe | EUREX | Databento | Nanosecond |
| FESX | Euro Stoxx 50 Future | Europe | EUREX | Databento | Nanosecond |
| FSMI | SMI Future | Europe | EUREX | Databento | Nanosecond |
| NIY | Nikkei 225 Future (JPY) | Asia | CME | Databento | Nanosecond |
| NKD | Nikkei 225 Future (USD) | Asia | CME | Databento | Nanosecond |
| HSI | Hang Seng Future | Asia | HKEX | HKEX direct | ~10ms |
| MHI | Mini Hang Seng Future | Asia | HKEX | HKEX direct | ~10ms |
| HHI | H-shares China Enterprises Future | Asia | HKEX | HKEX direct | ~10ms |
| MCH | Mini H-shares Future | Asia | HKEX | HKEX direct | ~10ms |

Three liquidity tiers: **high** (ES, FESX), **medium** (FDAX, FSMI, NIY, NKD), **low** (HSI, MHI, HHI, MCH).

---

## Pipeline Overview

```
[Raw data]
  Databento MBO .dbn.zst          HKEX OMD-D binary (.zip)
         │                                  │
         ▼                                  ▼
[Normalization]                    [Raw parser + Normalization]
  DatabentoAdapter                   hkex_raw_parser.py
  (ingestion/adapters/)              HKEXAdapter
         │                           (ingestion/adapters/)
         └──────────────┬────────────────────┘
                        ▼
              [Normalized MBO Parquet]
              provider-agnostic schema
              (data/normalized/)
                        │
                        ▼
              [MBP-1 Reconstruction]
              build_mbp1.py
              LOB state machine
              (data/reconstructed/)
                        │
                        ▼
              [Feature Engineering]
              OFI, VPIN, spread,
              lead-lag, alpha decay
              (data/features/)
```

The normalization layer produces a **provider-agnostic MBO schema** — the reconstruction
engine and all downstream feature code are identical regardless of whether the data comes
from Databento or HKEX. Adding a new exchange requires only a new adapter.

---

## Research API and temporal conventions

Use `import DestinyResearch as dr`, `dr.help()` and `dr.read?` in Jupyter. The generic `read()` and `scan()` functions provide Arrow-native data access; see the [API quickstart notebook](notebooks/tests/destiny_research_api.ipynb) and [temporal contract](docs/temporal_contract.md) for partition dates, scheduled trading dates, Research windows, UTC clocks and calendar coverage limitations.

Causal contract selection: see the [R0.5 roll policy](docs/roll_policy.md) and [diagnostic notebook](notebooks/tests/causal_roll_policy.ipynb). The new selector uses prior completed windows, with volume or trade-count metrics. Old same-day selection is removed.

## Trades Only — Research API

Trades Only is the exhaustive canonical MBO TRADE projection with 13 non-nullable
fields, fixed-point integer price (scale 1e9), original clocks and flags, and
physical `source_row_index`. Catalog registration is not a claim of historical
materialization or freshness. The core generator is qualified on synthetic
fixtures; real-data qualification and corpus generation remain gated.

```python
import DestinyResearch as dr

dr.contracts("NIY", dataset="trades")
dr.dates("NIYU25", dataset="trades")
# Requires an existing generated partition.
trades = dr.read("trades", "NIYU25", date="2025-06-16",
                 columns=["ts_event", "price", "size", "side"])
lineage = dr.partition_lineage("trades", "NIYU25", "2025-06-16")
```

Use `dr.scan("trades", ...)` for bounded-batch reads. The same physical-date,
receive-clock and Research-window filters apply as for MBO. No implicit
eligibility filtering, rolling, sorting or price conversion. Reads check the
canonical Arrow schema, not freshness; partition-local footer metadata is not
propagated to read/scan results. Source indices reset per physical partition:
retain the partition identity and source revision when using them as keys.
`partition_lineage` inspects the stored UTF-8 Destiny metadata for exactly one
file, without verifying the source hash or event content.

### Read-only generation planning (RD.5.B.2)

```python
plan = dr.plan_trades(products=["NIY"], mode="missing")
plan.summary
plan.partitions
plan.issues
plan.executable
```

Select exactly one of products, contracts, or all_products=True, optionally
restricted to a physical date or inclusive range. Exact contract/date
requests surface missing sources even if neither file exists; other scopes
use the observed union of MBO and tape keys. Broad discovery reuses the
metadata-only inventory (including other layers); incomplete traversal of
normalized/derived blocks the plan conservatively. No file or report is
written. Empty scopes, blocked rows and unresolved VERIFY decisions make the
plan nonexecutable. REPORT rows identify invalid existing tapes in missing
mode and are never overwritten by that mode.

Default verification is quick for missing/force and full for stale. Quick
checks cannot certify UP_TO_DATE; full verification hashes the source and,
when matching and compatible, independently compares all tape values,
order, counts and volume. Unknown access errors, unsafe paths and changed
snapshots block rather than authorize replacement. Missing/stale source
contents still require generator checks. Only explicitly compatible version
triples are accepted; Git commit differences alone do not invalidate data.
Plans retain source/destination physical identities for future executor
rechecks. Plans are observations, not locks; stop upstream and competing
writers. Execution is a separate explicit operator action, described below.

### Execute an approved Trades Only plan (RD.5.B.3)

The execution API is implemented; do not generate the historical corpus until
the synthetic and real-data canary gates have passed. Use a fresh Python
process from a clean identified Research checkout, stop upstream normalization
and all competing data writers, and inspect the plan before execution.

```python
# Explicitly select a small approved scope for qualification.
plan = dr.plan_trades(contracts=["NIYU25"], date="2025-06-16", mode="missing")
# Inspect plan.partitions, plan.summary, plan.issues and plan.executable.
# Call only after deliberate approval of this specific plan.
report = dr.execute_trades_plan(
    plan, confirm_plan_id=plan.plan_id, progress=True, on_error="stop",
)
report.summary
report.partitions
report.failures
```

The executor checks all planned file identities before writing, then again
before each operation. The builder checks the approved snapshots and any
verified source hash, and checks Git and snapshots again before atomic
publication. A changed plan is refused rather than silently replanned.
No new physical key is added to an approved scope. One worker, ZSTD default,
no full-corpus transaction, and no protection against uncooperative writers.

`on_error="continue"` continues only known local validation failures with
unchanged preconditions and Git context. I/O, context, unexpected errors,
audit errors and changed preconditions stop the run. Preflight refusal raises
without starting a run or writing audit artifacts. Once a run is initialized,
results distinguish PUBLISHED, SKIPPED, REPORTED, FAILED, NOT_RUN and UNKNOWN.
A KeyboardInterrupt in flight may leave UNKNOWN even if the tape was already
published; inspect the filesystem and lineage before resuming. Use a new
missing plan when sources/versions have not changed, otherwise stale.

Each initialized run records its plan, initial configuration, discovery
issues, incremental flushed JSONL journal and final Parquet/JSON summaries
under `audits/generation/trades/<run_id>/`. Audit failure does not invalidate
a tape already published; the returned report distinguishes AUDIT_FAILED
from generation outcomes. An interrupted or missing final report is not proof
of failure or success. No fsync/power-loss guarantee; the journal is not
transactional with tape publication. See
[execution and report conventions](docs/trades_only_execution.md).

## Data Management V4 — operator notebook

The tracked template is `notebooks/data_management.ipynb`. From the
repository root, create a local working copy without overwriting existing
operator settings or outputs:

```bash
cp -n notebooks/data_management.ipynb notebooks/data_management.local.ipynb
git check-ignore notebooks/data_management.local.ipynb
git status --short
```

Open the **local** notebook in the pinned Research kernel, after mounting
DATA_ROOT. Restart the kernel after changing Git revisions and stop all
ingestion/reconstruction and competing writers. The local notebook is
ignored by Git; do not force-add it or commit market-data observations.
When the template changes, back up your existing local notebook and copy
the new template explicitly; `cp -n` never updates an existing copy.

Run All on the shipped template/local copy is read-only. It inventories
storage, observed physical product/contract coverage, MBO/MBP-1 and
MBO/Trades parity, MBP-N coverage by depth, OHLCV coverage by interval,
footer/schema/path errors, rejected sidecars, temporary
files and legacy coverage. It then prepares an explicit Trades Only plan
(default all products, missing mode, quick verification). Quick inspection
reads metadata only; full verification may stream event rows without
writing. OHLCV and MBP-N planning are opt-in and disabled by default.
Matching keys are not freshness or acquisition-completeness claims.
Previews are bounded to 100 metadata rows by default.

To change the scope, edit section 7 and rerun sections 7–8. Inspect the
plan ID, complete action counts, issues, and replacements. Before executing
anything, obtain the appropriate qualification approval: B.4 synthetic
tests, C real-data canaries, D historical materialization. A read-only
corpus plan is not authorization to generate it.

Only after that approval, add a new cell to the ignored local notebook and
manually enter `generation_report = run_approved_plan()`. Type the full
displayed plan ID at the prompt. No shipped code cell calls this helper.
It consumes the approved plan before invoking the executor; a refusal or
interruption requires replanning. The notebook uses the conservative stop
policy. After the call, rerun only section 10 to inspect the returned report.
Running the setup/planning cells again clears the in-memory report; persistent
audits remain on disk. A manually added execution cell will prompt again if
rerun; remove it when finished to preserve the read-only Run All workflow.

The package API enforces Git provenance and snapshot checks. The notebook
does not bypass them. The copy is not a security sandbox; do not keep
permanent confirmation strings or bypass the approval prompt. No ingestion
or normalization is invoked by this notebook.

OHLCV sections 11–14 use explicit UTC bar dates and intervals. MBP-N
sections 15–18 use physical provider dates and explicit depths (1, 5, 10).
Enable only the relevant planning flag and inspect the plan; use
`run_approved_ohlcv_plan()` or `run_approved_mbpn_plan()` manually in the
ignored local copy after qualification-scope approval. MBP-N defaults to a
small example scope, not the full corpus. Missing unrequested depth is normal.
Full MBP-N freshness performs an exact bounded replay, not an independent
LOB oracle. Legacy MBP-1 stays separate. Audits are under
`audits/generation/mbpn/<run_id>/`; source work counters repeat by depth.
No mandatory historical MBP-N generation; RD.2.C real canaries must qualify
correctness and performance before wider on-demand materialization.

See [local qualification](docs/trades_only_qualification.md) and
[execution/report conventions](docs/trades_only_execution.md).

## Project Structure

```
destiny-research/
│
├── ingestion/
│   ├── adapters/
│   │   ├── base.py                  # Abstract adapter interface
│   │   ├── databento_adapter.py     # Databento MBO → normalized MBO
│   │   └── hkex_adapter.py          # HKEX OMD-D → normalized MBO
│   ├── schema.py                    # Normalized MBO schema + action/side enums
│   ├── market_config.py             # Instrument metadata and profile registry
│   ├── sessions.py                  # Exact UTC session primitives
│   ├── calendars.py                 # Versioned scheduled product calendars
│   ├── research_windows.py          # Research observation profiles
│   ├── validator.py                 # Per-event validation (STRICT / LOOSE modes)
│   └── ingest.py                    # Ingestion orchestrator CLI
│
├── hkex_parser/
│   ├── hkex_raw_parser.py           # OMD-D binary → raw Parquet (orders + trades)
│   └── messages.py                  # OMD-D message struct definitions
│
├── reconstruction/
│   └── build_mbp1.py                # Normalized MBO → MBP-1 LOB reconstruction
│
├── DestinyResearch/
│   ├── dr.py                        # Unified data access API (installable package)
│   ├── data/                        # Catalog, paths, readers and filters
│   ├── analytics/                   # Descriptive statistics
│   ├── tools/                       # Diagnostics and quick reference
│   └── features/
│       └── otr.py                   # Order-to-Trade Ratio intraday profile
│
├── tests/
│   ├── regression/                  # Golden-file regression tests (normalization + reconstruction)
│   ├── validation/
│   │   └── validate_mbp1_hkex.py   # 5-check microstructure invariant validator (HKEX)
│   ├── test_hkex_parser.py          # Unit tests — OMD-D binary parser
│   └── test_hkex_synthetic_cancel.py # Unit tests — HKEX adapter translate() logic
│
├── notebooks/
│   ├── 01_data_overview/            # Cross-market OTR, cancel rate, fill rate
│   ├── 02_hkex_artifacts/           # HKEX feed artifacts documentation
│   └── 03_rolling_metrics/          # Rolling OTR and cancel rate (NIY/NKD)
│
├── docs/
│   ├── hkex_omd_d_specificities.md  # HKEX OMD-D protocol details and bugs resolved
│   └── hkex_action_normalization_phase3.md  # Planned FILL_CANCEL/MODIFY normalization
│
└── reports/
    └── figures/                     # Exported static plots (PNG)
```

---

## HKEX Pipeline — A Note for Practitioners

Working with raw HKEX OMD-D data at the order-book level is non-trivial. Unlike Databento
(which abstracts away exchange-specific quirks), the HKEX feed requires careful handling
of several protocol-specific behaviors that are either underdocumented or documented
incorrectly in informal resources. This project implements a production-grade pipeline
and documents everything encountered.

### What makes HKEX different

**Protocol specifics:**
- Raw data ships as two separate binary files per day: one for order events
  (AddOrder/DeleteOrder/OrderbookClear) and one for trade events. These must be merged
  into a single chronological stream using the global `seq_num` counter as the sort key —
  timestamp-based merging produces incorrect results at millisecond ties.
- `DeleteOrder (332)` carries `price=0` and `quantity=0` in the raw feed — both fields
  must be resolved from a shadow state tracking resting orders by `(orderbook_id, order_id, side)`.
- `Trade (350)` carries the **passive** resting order's `order_id` (not the aggressor).
  The passive order must be decremented by the traded quantity — HKEX emits no separate
  fill event for this.
- HKEX never emits `ModifyOrder (331)`. Price/size changes are represented as
  Delete+Add pairs, which must be treated carefully in downstream feature engineering.

**Timestamp quirks:**
- The matching engine clock (`trade_time_ns`) has ~10ms precision despite nanosecond
  storage. The dissemination clock (`send_time_ns`) has ~1ms precision. These can
  diverge by up to ~15ms, causing trades to appear to execute outside the quoted spread
  in the reconstructed book when market makers re-quote within the jitter window.
  See `notebooks/02_hkex_artifacts/` for illustrated examples.

**order_id reuse:**
- `order_id` is not globally unique. The same value is reused across different contracts
  (different `orderbook_id`) and — for combination orders — across both sides of the book
  simultaneously. The shadow state and the reconstruction engine both key on
  `(order_id, side)` to handle this correctly.

All of these behaviors are documented in detail in `docs/hkex_omd_d_specificities.md`,
with root cause analysis, fixes applied, and known remaining limitations.

### Validation

Since HKEX does not sell a reference MBP-1 feed (unlike Databento for CME/EUREX),
the reconstruction is validated using microstructure invariants:

1. No crossed spread during continuous trading
2. Trade price within previous bid/ask spread
3. Spread ≥ 1 tick during continuous trading
4. No negative sizes
5. No side dropping to null during RTH except after CLEAR

Front-month contracts (HSIG26, MHIG26, HHIG26, MCHG26) achieve **RELIABLE** status
(0 crossed spreads, 0–0.002% outside spread) across all available trading days.

---

## Research Axes

1. **Order Flow Imbalance (OFI)** — bid/ask pressure asymmetry, alpha decay across horizons
2. **VPIN** — volume-synchronized probability of informed trading
3. **Cross-market lead-lag** — NIY/NKD price discovery; HSI/MHI size fragmentation
4. **Microstructure regimes** — OTR and cancel rate stability over time
5. **Order lifetime and iceberg detection** — cancel patterns, hidden liquidity

---

## Getting Started

### Requirements

- Python 3.11+
- Dependencies: see `requirements.txt`

```bash
git clone https://github.com/julienbaptiste/destiny-research.git
cd destiny-research
uv pip install -r requirements.txt
uv pip install -e .          # installs DestinyResearch package in editable mode
```

### Data

Raw data is not included in this repository. The pipeline supports:
- **Databento** — purchase MBO data via [databento.com](https://databento.com) and place
  `.dbn.zst` files in `data/binaries/provider=databento/`
- **HKEX** — purchase historical data via [data.hkex.com.hk](https://data.hkex.com.hk)
  and place zip archives in `data/binaries/provider=HKEX/product=OMDD/`

### Running the pipeline

```bash
# Parse HKEX binary → raw Parquet
python hkex_parser/hkex_raw_parser.py --month 2026-02 --products HSI MHI HHI MCH

# Normalize (Databento or HKEX) → provider-agnostic MBO Parquet
python -m ingestion.ingest hkex --product HSI MHI HHI MCH --month 2026-02
python -m ingestion.ingest file data/binaries/.../glbx-mdp3-20251001.mbo.dbn.zst

# Reconstruct MBP-1 LOB
python reconstruction/build_mbp1.py --product HSI HHI MHI MCH --all-data
python reconstruction/build_mbp1.py --product ES --all-data

# Validate HKEX reconstruction
python tests/validation/validate_mbp1_hkex.py --product HSI --contract HSIG26 \
    --date 20260202 20260203 20260210

# Run regression tests
python tests/run_all_checks.py --skip-pipeline
```

### Data access API

```python
import DestinyResearch as dr

# Load normalized MBO — RTH filtered
tbl = dr.get_mbo_front_rth("HSI", "2026-02-02")

# Load reconstructed MBP-1 — RTH filtered
tbl = dr.get_mbp1_front_rth("ES", "2025-10-10",
                              columns=["ts_recv", "bid_px_00", "ask_px_00",
                                       "bid_sz_00", "ask_sz_00"])

# Daily microstructure stats (DuckDB, zero RAM)
stats = dr.get_contract_stats("HSIG26", "2026-02-02")
print(stats["order_to_trade_ratio"], stats["cancel_rate"])

# Cross-market summary
df = dr.get_cross_market_summary(["ES", "FDAX", "HSI", "NIY"], "2026-02-02")
```

---

## Status

| Phase | Description | Status |
|-------|-------------|--------|
| 0 — Setup | Environment, Git, project structure | ✅ Done |
| 1 — Data Acquisition | Databento + HKEX pipelines | ✅ Done |
| 2 — Normalization & Reconstruction | Provider-agnostic MBO + MBP-1 LOB | ✅ Done |
| 3 — Feature Engineering | OFI, VPIN, lead-lag, alpha decay | 🔄 In progress |
| 4 — Alpha Decay & Robustness | IC rolling, regime analysis, cross-market | ⬜ Planned |
| 5 — Reporting | Paper draft, figures, GitHub polish | ⬜ Planned |

---

## Author

Julien — Quantitative Researcher