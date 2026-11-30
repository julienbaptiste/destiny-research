"""Read-only final R0.4 on-disk checks; never rebuild or refreeze goldens.

Verify the frozen corrected manifest using the physical SHA-256 fast path
and the existing bounded-memory semantic fingerprint on byte differences.
Separately check the published FSMI holiday against the observed TRADE rows.
This does not certify unresolved historical CME holiday hours.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

import duckdb

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))
# Use the exact same fingerprint implementation as the frozen goldens.
sys.path.insert(0, str(_REPO_ROOT / "tests" / "regression" / "shared"))

from config import DATA_ROOT
from DestinyResearch.data.catalog import contracts
from DestinyResearch.data.paths import partition_path
from fingerprint import file_sha256, semantic_parquet_fingerprint

_MANIFEST = _REPO_ROOT / "tests/regression/corrected/r0_1_r0_2/manifest.json"
_NAMESPACE = "corrected/r0_1_r0_2"


def check_fingerprint(path: Path, expected: dict) -> str:
    """Return physical/semantic match, or mismatch; never alter the source."""
    if not path.is_file():
        return "missing"
    if file_sha256(path) == expected["file_sha256"]:
        return "physical_match"
    actual = semantic_parquet_fingerprint(
        path, columns=expected["columns"], batch_size=expected["batch_size"]
    )
    fields = ("semantic_sha256", "schema", "columns", "batch_size",
              "row_count", "rows_hashed")
    return "semantic_match" if all(actual[k] == expected[k] for k in fields) else "mismatch"


def check_corrected_goldens(root: Path) -> list[dict]:
    """Resolve each manifest's physical contract/date, not legacy canary dates."""
    manifest = json.loads(_MANIFEST.read_text(encoding="utf-8"))
    if manifest["golden_namespace"] != _NAMESPACE or manifest["format_version"] != 1:
        raise ValueError("Unexpected corrected golden manifest")
    entries = manifest["entries"]
    if set(entries) != set(manifest["products"]) or len(entries) != 6:
        raise ValueError("Expected the six frozen corrected products")
    results = []
    for product, kinds in sorted(entries.items()):
        if set(kinds) != {"mbo", "mbp1"}:
            raise ValueError(f"Incomplete manifest for {product}")
        for kind, entry in sorted(kinds.items()):
            golden_path = (_REPO_ROOT / entry["golden"]).resolve()
            if not golden_path.is_relative_to(_MANIFEST.parent):
                raise ValueError("Golden must be in the corrected namespace")
            golden = json.loads(golden_path.read_text(encoding="utf-8"))
            expected = golden["full_fingerprint"]
            if (golden["golden_namespace"] != _NAMESPACE or
                    golden["product"] != product or golden["kind"] != kind or
                    expected["semantic_sha256"] != entry["semantic_sha256"] or
                    expected["row_count"] != entry["row_count"] or
                    expected["rows_hashed"] != expected["row_count"]):
                raise ValueError(f"Inconsistent corrected golden: {golden_path}")
            path = partition_path(kind, golden["contract"], golden["date"], root)
            status = check_fingerprint(path, expected)
            result = dict(product=product, dataset=kind, contract=golden["contract"],
                          partition_date=golden["date"], status=status)
            results.append(result)
            print(f"{product:5s} {kind:4s} {status}", flush=True)
    return results


def check_fsmi_closure(root: Path) -> dict:
    """Inspect all contracts on the published May 29, 2025 FSMI closure.

    A nonzero print count requires investigation; it is not automatically
    proof of continuous trading or a data defect. No files is inconclusive.
    """
    day = "2025-05-29"
    symbols = contracts("FSMI", date=day, data_root=root)
    results = []
    with duckdb.connect(config={"memory_limit": "2GB", "threads": 2}) as con:
        for contract in symbols:
            path = partition_path("mbo", contract, day, root)
            # Projection and grouped counts only; no event materialization.
            actions = dict(con.execute(
                "SELECT action, COUNT(*) FROM read_parquet(?, hive_partitioning=false) GROUP BY action",
                [str(path)],
            ).fetchall())
            results.append(dict(contract=contract, actions=actions))
    n_trades = sum(r["actions"].get("TRADE", 0) for r in results)
    status = "no_files" if not results else ("review_required" if n_trades else "no_trade_observed")
    return dict(product="FSMI", partition_date=day, status=status,
                files=len(results), trade_rows=n_trades, contracts=results)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=DATA_ROOT)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root, output = args.data_root.resolve(), args.output.resolve()
    if not root.is_dir():
        parser.error("Data root not found")
    if output.exists() or any(output.is_relative_to(root / layer) for layer in ("normalized", "reconstructed")):
        parser.error("Choose a new report path outside active dataset layers")
    results = check_corrected_goldens(root)
    fsmi = check_fsmi_closure(root)
    fingerprints_ok = len(results) == 12 and all(
        r["status"] in ("physical_match", "semantic_match") for r in results
    )
    report = dict(version="r0.4-final-v1", corrected_goldens=results,
                  corrected_goldens_pass=fingerprints_ok, fsmi_closure=fsmi,
                  scope="on-disk fingerprints and FSMI sample only; not full calendar qualification")
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as handle:
        json.dump(report, handle, indent=2)
        handle.write("\n")
    print(f"Corrected fingerprints: {sum(r['status'] in ('physical_match', 'semantic_match') for r in results)}/12")
    print(f"FSMI: {fsmi['files']} files, {fsmi['trade_rows']} TRADE rows, {fsmi['status']}")
    print(f"Report: {output}")
    return 0 if fingerprints_ok and fsmi["status"] == "no_trade_observed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
