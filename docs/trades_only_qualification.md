# RD.5.A — Trades Only V1: local code-only qualification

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
