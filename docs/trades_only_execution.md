# Trades Only V1 execution and reporting — RD.5.B.3

## Operational contract

Run from a fresh Python process in a clean Research checkout. Stop all upstream
normalization and other writers. The plan is an in-memory observation, not a
lock, a signed authorization token, or an adversarial security boundary.
Only the explicitly selected physical keys are executed. Pass the approved
plan ID explicitly; notebook approval UI is RD.5.B.4. No silent replanning.

Before any audit or data write, validate plan structure, canonical paths,
unique in-scope keys, action policy and observed source/destination identities.
Recheck identities before each action, after the source hash and before tape
publication; also verify the planned source SHA-256 if available. The builder
always verifies the staged tape independently and rechecks the clean Git
context before publication. One run identity is reused; full Git checks at
each publication are retained. Stat checks are not concurrency control.

Preflight rejection raises without creating a run. Failure to initialize the
audit directory/initial files raises AuditWriteError before any tape build.
It may leave a partially initialized audit directory. Once initialized, run
failures are reported as data; no global rollback. The default stop policy
stops on the first failure. Continue permits local ValueError/ArrowInvalid/
overflow validation defects only, after unchanged snapshots and Git recheck.
I/O, unknown failures, Git/precondition changes and audit failures stop even
under continue. Ambiguous source/read errors are conservatively systemic.
Use a fresh plan for every run. Do not retry an approved stale plan.

## Files

Under DATA_ROOT/audits/generation/trades/<run_id>/:

- plan.parquet: approved partition decisions including physical stat snapshots.
- plan_issues.parquet: observed discovery issues.
- run.json: immutable initial scope, settings, versions, Git identity and times.
- events.jsonl: flushed START and OUTCOME records per attempted decision.
- partitions.parquet: final Arrow-compatible per-key outcome, one row per
  planned key, including unattempted keys. quality_counters_json stores exact
  integer counters as a JSON object; absent metrics are null.
- summary.json: final aggregate report (written last).

All final JSON/Parquet artifacts use same-directory atomic publication. The
journal is append-only within the run and flushes Python buffers per event;
no fsync guarantee. Audit and tape publication are not one transaction. A
crash or KeyboardInterrupt can leave unmatched START, duplicate terminal
observations, a partial last line, missing summaries or unrecorded tape
publication. The filesystem and verified lineage are authoritative. Reconcile
ambiguous keys with full inspection before resuming; do not infer publication
from journal START or absence of OUTCOME. Never delete active staging files.

## Outcomes and metrics

PUBLISHED: builder returned after validation and atomic replacement.
SKIPPED: approved decision retained existing tape (not necessarily verified).
REPORTED: invalid tape retained under missing policy.
FAILED: operation failed before confirmed publication.
UNKNOWN: interrupted in-flight operation; publication not established.
NOT_RUN: no operation attempted.

Run status is COMPLETED, COMPLETED_WITH_ISSUES, STOPPED or INTERRUPTED.
AUDIT_FAILED overlays the run status when journal or final report persistence
failed; the underlying run_status and audit_errors remain available in the
returned report. Missing summary.json is not equivalent to a successful
summary write. Known published outcomes are never changed to FAILED by an
audit error. An interrupted or aborted process cannot guarantee a final
report. Best-effort progress is printed to stderr, at most roughly twice per
second plus completion/stop; ETA is a rough partition-count extrapolation.

Counts and volumes are exact integer sums of known successful publications,
not whole-corpus totals; aggregate sums use Python integers. Skips, failures
and unknown outcomes do not contribute. published_with_metrics and
metrics_complete distinguish incomplete metrics. Source byte size is the
compressed input file size, not actual bytes read (the source may be scanned
multiple times). Phase timings sum successful build phases. elapsed_seconds
includes preflight, audit initialization and run/journal close, but excludes
final report consolidation. Throughput is published source rows divided by
that elapsed time; selectivity is trade rows / source rows; storage reduction
is input bytes / output bytes. Undefined ratios are null. Peak RSS is the
process lifetime high-water mark, not a per-run delta or summed per-partition
RSS. Real-data performance qualification remains RD.5.C.

## Local synthetic gate

From the repository root in the pinned Research runtime:

```bash
python -m pytest tests/normative/test_trades_execution.py \
  tests/normative/test_trades_reporting.py \
  tests/safety_net/test_trades_run_failures.py -v
python tests/safety_net/run_candidate_preflight.py
```

All test fixtures use temporary roots. No historical generation is required or
authorized by this synthetic gate. Notebook integration and its safety gate
follow in B.4, then real-data canaries and resource qualification in C, then
historical materialization in D.
