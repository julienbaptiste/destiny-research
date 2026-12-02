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
