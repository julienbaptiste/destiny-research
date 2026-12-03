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
