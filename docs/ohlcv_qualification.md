# OHLCV qualification

## RD.3.B.6 — Operational qualification (synthetic only)

The goal is to qualify the integrated Research pipeline, not the historical
market-data corpus. RD.3.A qualifies the core aggregation separately. RD.3.C
must independently reconcile real tapes against bars; RD.3.D is the explicit
historical materialization gate.

### Run protocol

Use a fresh Python process and a clean Git checkout. Run from the Research
repository root in the project's virtual environment:

```bash
python tests/safety_net/run_candidate_preflight.py
python tests/validation/qualify_ohlcv_pipeline.py --rows 100000 --batch-size 100000 --seed 20261203
```

The qualifier creates a unique temporary data root, builds synthetic tapes
with the same fixture as the RD.3.A benchmark, and removes all temporary data
and audit artifacts at exit. No DATA_ROOT override is accepted. Output is a
JSON evidence report on stdout, with stage progress on stderr. Redirect
stdout to an external local file if a retained report is needed. A failed
check raises and exits nonzero; only completed evidence reports say PASS.
Do not commit local evidence or market data to the repository.

Default population: 100,000 prints on two physical tapes (both contain events
on the same UTC day), plus a late-arriving tape with 5% additional prints.
Three explicitly selected intervals (1s, 1m, 1d), deterministic event values,
negative prices, coarse aggressor categories, snapshot exclusions and
delayed/unreliable receive timestamps. Generator timestamps, filesystem stats,
plan IDs and timings are not byte-reproducible across runs. The benchmark
fixture intentionally contains no upstream MBO files.

### Acceptance matrix

| Stage | Required result |
|---|---|
| Initial build | 6 publications; 3 empty UTC-anchor partitions; exact print reconciliation |
| Full idempotence | 6 skips; every existing output retains bytes and stat identity |
| Changed approved snapshot | Refusal before audit/index/output writes |
| Stat-only change | Fresh full plan skips all 6 outputs |
| Modified first tape | 3 rebuilds, 3 skips; unaffected anchor unchanged |
| Distant physical tape arrives | 3 rebuilds, 3 builds, 3 skips |
| Previously known dependency absent | All affected frequencies BLOCK; no writes |
| Interruption in second staged validation | 1 published, 1 UNKNOWN, 7 NOT_RUN; old in-flight output retained; staging cleaned |
| Fresh recovery plan | 2 rebuilds, 7 skips |
| Final full verification | 9 skips; valid footer coverage of 3 UTC days for each interval, including 2 empty anchors |

Each planning call checks the filesystem for unexpected writes. Each executed
run checks the persisted plan, outcomes, JSON summary, audit event pairing,
approved publication scope, preserved nonpublished outputs and staging cleanup.
The interruption is injected at the staged-validation boundary, not a process
kill, power outage or concurrent-writer test. Resume only by replanning.

### Cross-frequency reconciliation

Read one sorted partition at a time using the public Arrow streaming reader.
Independently reaggregate 1s -> 1m and 1m -> 1d, including empty anchors.
Require exact equality of 15 fields: start/end, OHLC, trade count, volume,
signed price-size numerator, independently rounded half-even VWAP,
buy/sell/unknown volume, maximum receive timestamp and unreliable receive
count. For late count and late volume, enforce non-increase on coarsening;
the later closing time changes the lateness predicate. They are not additive.
This is a nested-frequency invariant, not an independent tape-to-bar oracle.
The existing independent staged validator and normative fixtures remain
required.

### Performance evidence and limits

Capture planning and execution wall time per stage, cross-frequency read and
reconciliation time, exact workload and unique-population counts, per-build
phase durations, bytes and throughput from the audit summaries, and
process-lifetime peak RSS. The same 2 GiB conservative synthetic RSS target as
RD.3.A applies on the supported Linux environment; an unavailable RSS reading
or exceeded budget fails qualification. No wall-time SLO is asserted without
a measured baseline. Optional larger runs up to 1,000,000 prints characterize
scale; they are not extrapolations to the historical lake. The qualifier has
one contract and a small file count, so cannot establish full-corpus discovery
cost, storage throughput or multi-contract scaling.

The successful synthetic evidence and complete preflight are required before
closing RD.3.B. Record the exact Git commit, command, test totals and measured
metrics in Destiny Internal. Neither this run nor a successful read proves
exchange acquisition completeness, transitive MBO freshness, live release
availability, historical corpus qualification or safety under concurrent
writers. Real-data canaries and independent tape-to-bar reconciliation are
separate RD.3.C gates.

## RD.3.C.1 — Read-only real-corpus diagnostics and proposed canaries

Stop all writers. From a clean checkout, run the preflight once and then
the full observed Trades Only diagnostic:

```bash
python tests/safety_net/run_candidate_preflight.py && \
python tests/validation/diagnose_ohlcv_corpus.py > /tmp/rd3c_canaries.json
```
The diagnostic hashes and projects all tape timestamps using the production
temporal index in full mode without publishing it. It reports per-product
physical-to-UTC date offsets (tape/date associations, not print counts),
expected UTC target keys, anchor-only and multi-contributor keys. Retain the
eleven RD.5.C baseline physical tapes (expected print counts checked; current
hashes reported, not compared to historical audit hashes). Select deterministic
stress cases per provider: multi-source, multi-UTC-date and largest cross-label
offset, and supplement sparse HHI/MCH with higher print-count tapes if observed.
NOT_OBSERVED is not a failed check or proof of absence beyond the observed corpus.
Selection uses tape workload proxies, then exact projected target print counts
for each selected dependency. Three frequencies are explicit; no calendar
Cartesian product or front selection. The manifest is a proposal, not a plan
ID or authorization to write. A subsequent independent qualifier must verify
all source identities, temporal coverage and exact bar fields. No file writes
apart from operator shell redirection; no index publication. Fail on missing
baselines, unresolved discovery or changed source snapshots. One JSON file is
sufficient for review; do not commit real-data results. RD.3.C.2/C.3 will add a
batch campaign with per-key evidence, consolidated summary and explicit
generation approval; no per-canary command sequence is needed.

## RD.3.C.2 — Independent qualifier and campaign runner

Stop all writers. Keep the approved C.1 JSON unchanged. After the candidate
preflight passes, run the independent discovery-only campaign:

```bash
python tests/validation/run_ohlcv_campaign.py --manifest /tmp/rd3c_canaries.json \
    > /tmp/rd3c_independent_discovery.json
```
The default mode never executes generation. It independently walks canonical
physical tapes, hashes each file, checks Arrow schemas and immediate source
footer identity, and obtains exact event-day counts and bounds via projected
DuckDB SQL with integer division. It compares all C.1 product coverage
metrics, exact selected dependencies and selected tape revisions, then
validates selected tape physical order, nullability and total volume with
Arrow batches. This is not a new independent MBO-to-tape qualification or
exchange completeness check. Only the observed corpus is covered.

The independent bar qualifier projects one canary's dependency set at a time
into a bounded DuckDB session (one thread, 512MB buffer-manager memory limit,
private temporary spill directory; not an RSS hard limit). It computes
population/exclusion counters, OHLC ordered by event/physical file/ordinal,
volumes, exact signed HUGEINT price-size sum, lateness and unreliable clock
counts. Python Fraction rounds VWAP half-even exactly. Compare every field
of every physical Arrow bar, all footer counters, canonical dependency JSON
and revision digests. Source and destination snapshots must remain stable.
No production temporal index, generator aggregation or production bar
validator is used in the independent computation.

RD.3.C.3 is a separate operator gate. Once C.2 is accepted, the generation
campaign command is:

```bash
python tests/validation/run_ohlcv_campaign.py --manifest /tmp/rd3c_canaries.json \
    --generate > /tmp/rd3c_campaign.json
```
It requests one interactive campaign ID, binding exact UTC keys, frequencies,
source revisions and missing-only policy. The current API supports one exact
date with a contract list, so each date group gets a fresh full plan, checked
against the approved key set and source revisions. Only BUILD/MISSING and
SKIP/UP_TO_DATE may proceed. The runner forwards the plan ID only within
the approved scope. No force or overwrite. Any unresolved plan or generation
failure stops further generation; already published files remain. Existing
outputs require exact full freshness; --verify-only never generates. All
39 independent per-key checks and generation reports are collected in a
single JSON on stdout; progress and approval prompts use stderr. Production
audit artifacts retain each generation run. On interruption, inspect audit
files and replan; no corpus transaction or asynchronous resume. Do not commit
local evidence. Full corpus scans repeat by date group; optimize only after
measurement. Do not execute --generate before RD.3.C.3 approval.

## RD.3.C.4 — Full-corpus empirical clock audit

Stop all writers. Keep the approved C.1 manifest unchanged. Run the preflight
and then the read-only audit:

```bash
python tests/safety_net/run_candidate_preflight.py && \
python tests/validation/audit_ohlcv_clocks.py --manifest /tmp/rd3c_canaries.json \
    > /tmp/rd3c_clock_audit.json
```
The audit repeats independent discovery, validates the C.1 corpus totals,
temporal profiles and selected tape revisions, and records a digest of every
observed tape revision. It uses projected DuckDB reads, one contract at a
time, with a single thread, 512MB buffer-manager memory limit (not a hard
RSS bound) and a private temporary spill directory. No output bars, temporal
index or source files are modified. Check available temporary storage; exact
pooled quantiles may spill or use additional process memory.

Report exact count/volume pairs for all, eligible and excluded prints,
overlapping exclusion reasons, and overlapping clock anomalies on both
all and eligible populations: zero event, zero receive, receive before event,
equal clocks, bad receive flag and coarse event flag. For Databento, reliable
means eligible with nonzero receive, receive >= event and no bad receive flag.
Event zero is reported independently, not silently added as a new exclusion.
For HKEX, all eligible clocks are unreliable for capture-lateness purposes;
the descriptive signed SendTime minus event-time distribution includes only
eligible nonzero clock pairs. The tape cannot distinguish an actual TradeTime
from fallback to SendTime, so zero differences cannot establish zero latency.
No capture-lateness estimates are made for HKEX.

Report pooled per-product and per-provider discrete empirical quantiles
(min, P50, P90, P99, P99.9, max) in integer nanoseconds; no averaging of
quantiles across partitions. For 1s, 1m and 1d bars, report total eligible
bars, bars containing at least one reliable print and, for Databento, exact
print count, volume and affected-bar count at grace periods 0, 100us, 1ms,
10ms, 100ms and 1s. A print is still late when ts_recv >= ts_end + grace:
equality is counted as late, consistent with the V1 closing boundary.
A bar is affected if at least one reliable eligible print satisfies the
predicate, counted once per contract/bucket even across physical tapes.
Unreliable prints cannot establish a release time. Count and volume fractions
use reliable print populations; affected-bar fractions use both all eligible
bars and bars with a reliable print. Undefined denominators yield null.
HKEX cutoff metrics are null, not zero. Contract-level additive counters
allow outlier identification; distribution quantiles are pooled separately.

A PASS certifies audit execution and internal population consistency, not a
latency SLO. No fixed grace period is selected or applied to OHLCV output.
Review tails and impact before defining any downstream causal replay policy.
Observed receive times exclude unobserved data acquisition, transport to the
strategy, processing and publication delays. No live release guarantee.
