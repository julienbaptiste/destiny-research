# RD.5.A/B — Trades Only V1: local code-only qualification

The RD.5.A procedure below is retained as the historical core-generator gate.
For the current RD.5.B integration gate, also run the final section.

## Scope and preconditions

This gate qualifies the single-partition generator with synthetic fixtures
only. It does not qualify historical market data, performance, source
acquisition completeness, or downstream trading semantics.

- Use the Research environment (requirements.txt pins PyArrow 23.0.1 and
  DuckDB 1.4.4). Run from the repository root in a fresh Python process.
- Review the current Research PR #11 head and keep the worktree clean. Git
  metadata cannot identify stale imported code from an older notebook kernel.
- The tests use temporary directories, not the configured historical data root.
  Do not call the historical generator or overwrite existing data in this gate.
- No concurrent upstream normalization or competing destination writer when
  real generation is later approved. Stat checks are not a lock, and power-loss
  durability is outside V1.

## Step 1 — Confirm environment and revision

```bash
git status --short
git rev-parse HEAD
python -c "import sys, pyarrow, duckdb, numpy; print(sys.version); print('pyarrow', pyarrow.__version__, 'duckdb', duckdb.__version__, 'numpy', numpy.__version__)"
```

Record the exact revision and versions. An empty git status is required for
qualified generation. Do not silently stash/discard unrelated work.

## Step 2 — Targeted synthetic gate

```bash
python -m pytest \
  tests/normative/test_trades_schema.py \
  tests/normative/test_trades_extraction.py \
  tests/normative/test_trades_lineage.py \
  tests/normative/test_trades_validation.py \
  tests/safety_net/test_trades_atomicity.py -v
```

Expected coverage: 15 schema/layout, 38 extraction, 22 lineage/statistics,
36 validation and 33 generation/atomicity cases (144 total at A.5 review).
Confirm actual collection and results. The Git fixture requires the Git
executable; a skip is not equivalent to a passed provenance check. Any
failure or unexplained skip blocks the gate.

The validator tests include incorrect field values at unchanged count/volume,
missing or duplicated prints even when the generator's counts match its own
mistake, a real checksummed Parquet page mutation with readable footer, and
different batch boundaries. Atomicity tests include source/staged-reader and
writer failures, late source/Git changes, cleanup failures, source/destination
symlinks, invalid input and semantic idempotence across batch sizes.

## Step 3 — Existing candidate preflight

```bash
python tests/safety_net/run_candidate_preflight.py
```

All suites must pass, including the existing MBO/MBP-1 normative and
safety-net tests, without modifying corrected golden references. This
preflight does not execute the historical golden comparisons or canaries.

## Review evidence and next gate

Report exact commit, Python/dependency versions, targeted pytest summary
(pass/fail/skip), and full preflight summary. Preserve failure tracebacks
for diagnosis. Do not publish proprietary observations in the public repo.

A.5 is complete only after the code review and operator-reported successful
local gate have been recorded. Keep PR #11 draft until review and local
qualification succeed. RD.5.B will then integrate the public reader/catalog
and explicit generation planning, reports and modes. RD.5.C will qualify
real-data canaries and measure peak RSS, throughput, and individual phases;
historical materialization remains gated on that qualification (RD.5.D).

The source is scanned for a physical hash, extraction and independent
validation. Output is written with page checksums and re-read. Source
checksums are verified where present. Memory/performance targets remain
unmeasured, as do the practical implications of sparse output row groups.

## RD.5.B — final operator/API synthetic gate (Research PR #12)

Use the same pinned runtime and exact revision checks as above; include
`nbformat`, `IPython`, and `pandas` for the notebook display tests. B.1/B.2/B.3
were reported green by the operator during incremental development; this
final gate re-runs the complete combined candidate. Record the actual local
HEAD, dependency versions, collected/pass/fail/skip counts and any tracebacks.

```bash
git status --short
git rev-parse HEAD
python -c "import sys, pyarrow, duckdb, numpy, nbformat, IPython, pandas; print(sys.version); print('pyarrow', pyarrow.__version__, 'duckdb', duckdb.__version__, 'numpy', numpy.__version__, 'nbformat', nbformat.__version__, 'IPython', IPython.__version__, 'pandas', pandas.__version__)"
python -m pytest tests/normative/test_data_management.py -v
python tests/safety_net/run_candidate_preflight.py
```

The notebook tests validate nbformat and compile/execute the actual shipped
code cells sequentially in a Python namespace against temporary synthetic
roots (not a browser/kernel integration test). Run All is checked twice with
generation, prompts, and event reads forbidden; tests cover wrong
confirmation, blocked/empty scope, a real synthetic generation/report,
consumed approval on execution failure, and stale approval cleared after
failed replanning. Eight expected cases; confirm collection and pass counts.

Optional operator smoke check after tests: copy the reference notebook with
`cp -n notebooks/data_management.ipynb notebooks/data_management.local.ipynb`,
verify the ignored path with `git check-ignore`, open it in a fresh kernel
and Run All without adding a manual execution cell. The default quick
plan is read-only, even for the full mounted corpus; inspect counts and
issues, but do not execute. Confirm no new tape or audit run and a clean Git
working tree. Do not commit the local notebook or its outputs.

The combined synthetic gate and operator review must pass before merging
Research #12. The next gate is RD.5.C: explicitly approved real-data canaries,
independent row/volume reconciliation, all ten products, zero-trade cases,
corrected golden protection and measured resources. No historical generation
is authorized by this gate; RD.5.D follows separately.

## RD.5.C — independent published-tape qualification

The external validator is `tests/validation/qualify_trades.py`. It never
calls the generator, its validation engine, its freshness parser or its
quality aggregation implementation. It reuses canonical path and source
schema definitions and generic file-identity/atomic-report helpers. It
independently specifies the 13 tape fields, V1 metadata and quality masks.

For each explicitly selected physical contract/date it:

1. Opens canonical MBO and Trades Only files, rejects unsafe paths, hashes
   their exact bytes using bounded-memory reads, validates both Arrow
   schemas and the 14 mandatory Destiny footer entries. The source hash,
   path, byte size and row count must match the source. Recorded mtime is
   diagnostic when physical SHA matches. V1 schema/contract/generator
   versions are explicitly 1.0.0. A supplied expected generator commit is
   checked against the footer; the qualifier's own checkout need not be the
   generator's checkout.
2. Uses DuckDB scalar aggregates independently on MBO action = TRADE and the
   entire tape. Exact counts and HUGEINT integer volumes, side counts and
   volumes, all provider and normalization flag masks (including unknown
   bits), zero/negative/undefined price diagnostics and zero quantity,
   timestamp and order IDs must reconcile. SQL does not filter anomalies.
3. Streams both files in physical order with Arrow and verifies every
   inherited field and zero-based absolute source_row_index, independent of
   generator batch/row-group boundaries. Nulls, source identity errors,
   missing, duplicate, reordered and extra rows fail even when aggregate
   count and volume agree. Parquet checksums are verified where present.
4. Rechecks both descriptors/path snapshots; a changing or unresolved file
   fails qualification. Stop all competing writers; these checks are not a
   filesystem lock. No global sort or full-partition materialization.
5. Emits JSON including check outcomes, exact reconciliation, SQL counters,
   source and tape SHA-256, lineage, dependency versions and elapsed time.
   Exit 0 means PASS; exit 2 means qualification FAIL. Invalid arguments,
   output I/O failures or interruption also do not produce a successful
   exit. Omitted --output means stdout only. With --output, the new JSON
   must be below DATA_ROOT/audits/qualification/trades, and is published
   atomically without overwriting an existing report under the single-writer
   assumption. No dataset or golden is modified.

Default 100,000 batch rows, at most 1,000,000 per batch; DuckDB uses one
thread and a 512MB buffer-manager memory limit (not a hard process RSS cap).
Arrow scans use one thread. Report elapsed time is qualification time,
not generation time. Memory/throughput measurements of real generation
remain a separate gate; no exchange completeness, causal availability or
trading conclusion is implied by PASS.

### Local qualification of the validator

```bash
python -m pytest tests/normative/test_qualify_trades.py -v
python tests/safety_net/run_candidate_preflight.py
```

32 expected synthetic cases (confirm actual collection), including hand-built
tapes independent of the builder and a cross-check of actual builder output.
They use temporary roots only. Do not generate any historical tape in this
test step.

### First real canary: NIYU25 / 2025-06-16

The operator's first successful generation summary recorded 506,929 MBO
rows, 9,726 prints and 19,315 lots, with one published partition and no
audit errors. These are comparison targets, not hardcoded pass criteria.
After synthetic tests pass, from the repository root in the Research
environment with all data writers stopped:

```bash
python tests/validation/qualify_trades.py \
  --contract NIYU25 \
  --date 2025-06-16 \
  --expected-generator-commit f55fc80b93d4a5d3995c701d42d4d52399ead05c \
  --output audits/qualification/trades/NIYU25_20250616_v1.json
```

The expected commit is the Research #12 squash merge used for the proposed
first canary; the report must verify this rather than assume it. Investigate
any mismatch; do not overwrite or regenerate the existing tape to force a
PASS. Repeat qualification with a new report filename as needed.

Share the resulting audit JSON locally for review, not by committing market
observations to the public repository. Compare it to the generation summary.
The first canary is not completely qualified until independent evidence is
reviewed. Idempotence (same ordered observations, not necessarily same
Parquet bytes), all ten products, zero-trade real partitions, isolated
generation resource measurements and corrected MBO/MBP-1 golden checks
remain separate RD.5.C requirements. RD.5.D historical materialization
remains gated.
