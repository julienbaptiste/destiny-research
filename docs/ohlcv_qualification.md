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

## RD.3.C.5 — Regression and historical plan projection

Stop all writers. Keep the original C.1, C.3 and C.4 JSON reports outside
the repository. From a clean checkout, launch one command:

```bash
python tests/validation/qualify_ohlcv_regression.py \
    --manifest /tmp/rd3c_canaries.json \
    --campaign /tmp/rd3c_campaign.json \
    --clocks /tmp/rd3c_clock_audit.json \
    --execute-skips > /tmp/rd3c_regression.json
```
The CLI runs candidate preflight once in a child process. It streams logs
to stderr and records the exit code and exact summary lines in the JSON.
A failed preflight prevents any data operation.

The independent discovery must match the C.1 manifest and full C.4 revision
digest (including mtime; deliberate evidence freeze, not a change to the
production content-revision policy). Exactly the C.3 canary output files must
exist with matching SHA-256 and sizes. One global missing/full plan is checked
against every independently resolved target key and ordered dependency
manifest. The observed historical corpus should yield 23,760 keys:
39 SKIP/UP_TO_DATE, 23,721 BUILD/MISSING. The global plan is NEVER executed.
Unexpected output scope or action fails qualification rather than attempting
a repair. C.4 population and bar expectations are carried forward for RD.3.D.

Requalify all 39 canary partitions independently and compare every reported
statistic, output SHA, bytes, generator commit and revision digest with C.3.
Exercise the public streaming reader and reconcile rows, trade counts and
volumes; this is a reader regression check, not a second exact bar oracle.

With --execute-skips, one interactive campaign ID authorizes only existing
canary keys and unchanged source/output identities. Each UTC-date group
gets a fresh full plan; every action must be SKIP/UP_TO_DATE. No BUILD,
REBUILD, REPORT, VERIFY or BLOCK may execute. Each run must finish with zero
publications and exact SKIPPED outcomes. Rehash and compare output stat
identity before/after each run. The normal executor may publish an updated
temporal index and write run audits: these are authorized by the explicit
confirmation, and are not OHLCV changes. Without --execute-skips, the audit
is read-only and tests planning idempotence only, not the actual no-op
executor. A successful read-only run does not close the executed C.5 gate.

Record global planning time, independent qualification time, public read
time, per-group no-op planning/execution times, exact test summaries and
parent-process RSS (preflight runs separately). The accepted synthetic/real
canary memory target is less than 2 GiB. Cache state is uncontrolled; these
are observed wall times, not storage benchmarks. A global plan is an
estimate of the exact approved historical scope at this instant, not an
authorization for RD.3.D or a measurement of full historical execution.
See [C.4 empirical clock findings](ohlcv_clock_findings.md) for the frozen
baseline and future research notebook scope.

## RD.3.C.6 — Real-data qualification close-out (2026-12-03)

The operator accepted C.1–C.5 and the final preflight at tested commit
`6dfd473ce88ccc596f8a335cdd16ea5f7e27931c` (clean checkout). C.3 generated
the approved canaries; C.5 requalified all of them, checked their physical
hashes and reader totals, and executed only SKIP/UP_TO_DATE plans. The
global historical missing/full plan was reconciled against independent
discovery but deliberately not executed. No production module changes in
this qualification PR. C.6 is a documentation-only close-out; the tested
commit remains the evidence anchor, rather than a claim of tests rerun on
the documentation commit.

Retain the original five JSON files (canaries, independent_discovery,
campaign, clock_audit and regression) in a durable private audit location
outside Git, not only in /tmp. The private Internal close-out records the
exact evidence hashes, metrics and acceptance scope. Do not commit raw
market data or operator-specific reports. The clock analysis and future
notebook scope are preserved in [empirical clock findings](ohlcv_clock_findings.md).

RD.3.D requires a freshly approved global missing/full plan with the frozen
source revision digest, exact historical keys and approved canary hashes.
Reconcile all materialized keys, physical schema, lineage and population/
volume/bar counters per product and interval, including pre-existing SKIPs
(the generation summary counts newly published data only). Full post-run
freshness and independent canary requalification are mandatory; retain
per-run audit records. Report build, orchestration, validation, storage and
peak memory separately. No historical generation is authorized by C.6.
Stop on unresolved dependencies or changed evidence and explicitly replan.
No causal release policy, completeness beyond observed tapes, concurrent
writer guarantee or new empirical strategy claim is established by this gate.


## RD.3.D.1 — Historical campaign runner

Stop all upstream and competing writers. Store the five original C.1–C.5
JSON files in DATA_ROOT/audits/qualification_baseline/rd3c_ohlcv. The CLI
verifies the exact frozen byte hashes (as recorded in Internal C.6) before
parsing, and verifies all semantic report linkage and the current full
source revision digest. No baseline mutation. Use the same clean Git
checkout and dependency environment as the approved production candidate.

First run the default, plan-only command (includes preflight):

```bash
python tests/validation/materialize_ohlcv_history.py
```

This checks independent discovery, original canary hashes, the exact output
inventory and every planned key/dependency/action against the independent
catalogue. Expected initial global plan: 23,721 BUILD/MISSING and 39
SKIP/UP_TO_DATE. No OHLCV writes or index publication. It persists a unique
report and plan rows under audits/qualification/rd3d/<campaign_uuid>/.
The plan-only ID is evidence, not a token reusable by another process.

After the operator reviews the plan-only result and authorizes D.2/D.3,
rerun with --execute. A new complete plan is generated and persisted before
the prompt; the operator types its exact plan ID in the same process.
Only missing/full with BUILD/MISSING or SKIP/UP_TO_DATE is allowed.
No force, stale repair, overwrite or competing writer. The executor retains
its native production audit journal. If any failure, inspect that journal
and the campaign report before deciding to resume. --resume permits
additional existing canonical outputs only if their full verification
passes; original canaries must still match C.3 byte hashes. Always make
a fresh plan and obtain a new approval; no reuse of prior plan IDs.
The campaign does not silently delete staging files or repair invalid ones.

After execution, check every outcome against its exact approved key and
action, unchanged preexisting output stat identities and source snapshots.
Independently walk all expected outputs, verify physical schemas and lineage,
hash each file, check footer and actual projected row counters, order,
alignment, empty partitions and exact count/volume totals per product and
frequency against C.4/C.5. Persist each result to reconciled_partitions.jsonl.
The final production full plan must exactly validate all 17 fields and
return SKIP/UP_TO_DATE for every key; it is not executed (no redundant
full-corpus no-op writes). The original canaries are also requalified using
the independent DuckDB exact oracle. This is independent exhaustive
physical/counter reconciliation plus production full exact verification,
not an independent DuckDB 17-field oracle for every historical bar.

The report records preflight, baseline hashes, plans, native run ID/path,
publication metrics, entire corpus counts, timings, final canary evidence
and process peak RSS. The 2 GiB acceptance budget is checked before approval
and after verification; it is not a hard memory cap. Preflight process RSS
is separate. No runtime guarantee, corpus transaction or power-loss
durability; atomic checkpoints and production audit journal support
diagnosis and explicit replanning after interruption.

## RD.3.D.6 — Historical materialization close-out (2026-12-03)

Operator accepted D.1–D.6. Tested clean code head
`fa5e3a580b4e1bbb1f4e1e0cd072524039915a18`: 817 preflight tests passed
(99 safety-net, 718 normative). Historical missing/full campaign completed:
23,721 publications and 39 original canaries preserved. Independent
exhaustive file/schema/lineage/counter reconciliation passed for all
23,760 outputs, with 6,945,019 bars including 16,863 empty partitions.
Final full exact production verification returned 23,760 SKIP/UP_TO_DATE;
the plan was intentionally not executed. All 39 independent exact DuckDB
canary comparisons passed and their original SHA-256 remained unchanged.
Source revisions and frozen C.6 evidence matched. Peak runner RSS
917,721,088 bytes; campaign 2,972.507 s plus 19.264 s preflight.
No production module changes in this PR. Final documentation-only commit
does not claim a fresh test execution. Private Internal audit retains
the report hashes and exact metrics; preserve the native generation audit,
campaign directory (initial/final plans and reconciled_partitions.jsonl)
and original plan-only and materialization JSON files in durable private
storage, not in Git.

The gate qualifies the observed Trades corpus, not upstream acquisition
completeness, transitive MBO freshness, or causal bar availability.
Independent exact 17-field oracle covers the canaries; production exact
validation covers every historical bar. No all-corpus executed no-op,
concurrent-writer guarantee or power-loss durability claim. Retain the
existing engine; the largest measured build component is unallocated
overhead, not yet a profiled bottleneck. Investigate only if operational
cost warrants it. For subsequent maintenance use the regular planning
and execution API, not this frozen-baseline historical runner.
MBP-N requires its own approved contract and L1 parity, provider atomic
event-group semantics and bounded-memory depth reconstruction. Reuse
operational patterns, not OHLCV aggregation logic.
