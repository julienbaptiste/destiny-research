"""Small independent fixtures for the final read-only qualification helper."""
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from qualify_r0_4 import check_fingerprint, check_fsmi_closure
from fingerprint import semantic_parquet_fingerprint
from DestinyResearch.data.paths import partition_path


def test_fingerprint_fast_path_semantic_fallback_and_mismatch(tmp_path):
    path = tmp_path / "test.parquet"
    table = pa.table({"value": [1, 2, 3]})
    pq.write_table(table, path, compression="NONE")
    expected = semantic_parquet_fingerprint(path, batch_size=2)
    assert check_fingerprint(path, expected) == "physical_match"
    pq.write_table(table, path, compression="zstd")
    assert check_fingerprint(path, expected) == "semantic_match"
    pq.write_table(pa.table({"value": [1, 2, 4]}), path)
    assert check_fingerprint(path, expected) == "mismatch"
    assert check_fingerprint(tmp_path / "missing.parquet", expected) == "missing"


def test_fsmi_closure_checks_all_available_contracts(tmp_path):
    assert check_fsmi_closure(tmp_path)["status"] == "no_files"
    for contract, actions in (("FSMIM25", ["ADD", "CLEAR"]), ("FSMIU25", ["CLEAR"])):
        path = partition_path("mbo", contract, "2025-05-29", tmp_path)
        path.parent.mkdir(parents=True)
        pq.write_table(pa.table({"action": actions}), path)
    report = check_fsmi_closure(tmp_path)
    assert report["status"] == "no_trade_observed"
    assert report["files"] == 2
    path = partition_path("mbo", "FSMIU25", "2025-05-29", tmp_path)
    pq.write_table(pa.table({"action": ["TRADE"]}), path)
    report = check_fsmi_closure(tmp_path)
    assert report["status"] == "review_required"
    assert report["trade_rows"] == 1
