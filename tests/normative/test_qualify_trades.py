"""Independent qualification gate on explicitly constructed synthetic tapes."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.derived.schemas import TRADES_SCHEMA
from DestinyResearch.data.paths import partition_path
from ingestion.schema import NORMALIZED_MBO_SCHEMA

_VALIDATION = Path(__file__).resolve().parents[1] / "validation"
sys.path.insert(0, str(_VALIDATION))
import qualify_trades as q


CONTRACT, DAY, COMMIT = "ESZ25", "2025-10-01", "a" * 40


def _write_source(root, *, actions=None, wrong_identity=False):
    path = partition_path("mbo", CONTRACT, DAY, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    actions = actions if actions is not None else ["ADD", "TRADE", "FILL", "TRADE",
                                                  "TRADE", "CANCEL", "TRADE"]
    rows = []
    for i, action in enumerate(actions):
        rows.append(dict(ts_event=100+i, ts_recv=200+i,
                         venue="CME", product="ES", contract="ESZ25",
                         action=action, side="BID", price=100+i, size=i,
                         order_id=i+1, flags=0, norm_flags=0, sequence=i//2,
                         subsequence=i%2, publisher_id=1, instrument_id=2))
    if len(rows) == 7:
        rows[1].update(size=(1 << 32)-1, flags=129, norm_flags=65)
        rows[3].update(side="ASK", price=-100, size=7, flags=32, norm_flags=8)
        rows[4].update(side="NONE", price=0, size=0, order_id=0, ts_recv=0)
        rows[6].update(side="OTHER", price=(1 << 63)-1, size=2, ts_event=0)
    if wrong_identity:
        rows[0]["contract"] = "ESH26"
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA),
                   path, row_group_size=2, write_page_checksum=True)
    return path, rows


def _write_tape(root, source, rows, *, mutate=None, metadata_changes=None, schema=TRADES_SCHEMA):
    dest = partition_path("trades", CONTRACT, DAY, root)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tape = [{**{name: row[name] for name in TRADES_SCHEMA.names if name != "source_row_index"},
             "source_row_index": i} for i, row in enumerate(rows) if row["action"] == "TRADE"]
    if mutate:
        mutate(tape)
    metadata = {
        "destiny.dataset": "trades", "destiny.schema_version": "1.0.0",
        "destiny.contract_version": "1.0.0", "destiny.generator.version": "1.0.0",
        "destiny.source.dataset": "mbo", "destiny.source.path": source.relative_to(root).as_posix(),
        "destiny.source.sha256": sha256(source.read_bytes()).hexdigest(),
        "destiny.source.size_bytes": str(source.stat().st_size),
        "destiny.source.mtime_ns": str(source.stat().st_mtime_ns),
        "destiny.source.row_count": str(len(rows)),
        "destiny.generator.git_commit": COMMIT,
        "destiny.generated_at_utc": "2026-12-02T08:00:00+00:00",
        "destiny.trade_count": str(len(tape)),
        "destiny.trade_volume": str(sum(row["size"] for row in tape)),
    }
    for key, value in (metadata_changes or {}).items():
        if value is None:
            del metadata[key]
        else:
            metadata[key] = value
    table = pa.Table.from_pylist(tape, schema=schema).replace_schema_metadata(metadata)
    pq.write_table(table, dest, row_group_size=3, write_page_checksum=True)
    return dest


def _snapshot(root):
    return {p.relative_to(root): (p.read_bytes(), p.stat().st_mtime_ns)
            for p in root.rglob("*") if p.is_file()}


@pytest.mark.parametrize("batch_size", [1, 2, 5, 100_000])
def test_exact_parity_across_batch_and_row_group_boundaries(tmp_path, batch_size):
    source, rows = _write_source(tmp_path)
    dest = _write_tape(tmp_path, source, rows)
    before = _snapshot(tmp_path)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY, batch_size=batch_size,
                                 expected_commit=COMMIT)
    assert result["status"] == "PASS", result
    assert set(result["checks"]) == {"schemas", "lineage", "duckdb_aggregates",
                                      "arrow_rows", "snapshots_unchanged"}
    assert result["exact_reconciliation"] == dict(source_row_count=7, trade_count=4,
                                                  trade_volume=(1 << 32)+8)
    counts = result["duckdb_source"]
    assert counts == result["duckdb_tape"]
    assert counts["side.BID.volume"] == (1 << 32)-1
    assert counts["side.ASK.volume"] == 7
    assert counts["side.NONE.count"] == counts["side.OTHER.count"] == 1
    assert counts["flags.F_LAST"] == counts["flags.unknown_bits"] == 1
    assert counts["flags.F_SNAPSHOT"] == 1
    assert counts["norm_flags.N_SYNTHETIC"] == counts["norm_flags.unknown_bits"] == 1
    assert counts["norm_flags.N_VALIDATION_ANOMALY"] == 1
    for key in ("price.undefined", "price.zero", "price.negative", "size.zero",
                "ts_event.zero", "ts_recv.zero", "order_id.zero"):
        assert counts[key] == 1
    assert result["tape_sha256"] == sha256(dest.read_bytes()).hexdigest()
    assert _snapshot(tmp_path) == before
    assert not (tmp_path / "audits").exists()


@pytest.mark.parametrize("actions", [[], ["CLEAR", "ADD", "FILL"]])
def test_empty_tape_is_valid(tmp_path, actions):
    source, rows = _write_source(tmp_path, actions=actions)
    _write_tape(tmp_path, source, rows)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "PASS", result
    assert result["exact_reconciliation"] == dict(source_row_count=len(actions),
                                                  trade_count=0, trade_volume=0)
    assert all(value == 0 for value in result["duckdb_tape"].values())


@pytest.mark.parametrize("mutation,field", [
    (lambda t: t[0].update(price=999), "price"),
    (lambda t: t[0].update(source_row_index=0), "source_row_index"),
    (lambda t: t[0].update(sequence=999), "sequence"),
    (lambda t: t.reverse(), "source_row_index"),
    (lambda t: t[0].update(instrument_id=99), "instrument_id"),
])
def test_equal_aggregates_cannot_hide_event_mismatch(tmp_path, mutation, field):
    source, rows = _write_source(tmp_path)
    _write_tape(tmp_path, source, rows, mutate=mutation)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "FAIL"
    assert result["checks"]["duckdb_aggregates"] == "PASS"
    assert f"field={field}" in result["error"]
    assert "arrow_rows" not in result["checks"]


def test_duplicate_compensating_omission_detected_even_with_equal_aggregates(tmp_path):
    source, rows = _write_source(tmp_path, actions=["ADD", "TRADE", "TRADE"])
    # Make the two prints logically identical except their physical ordinals.
    rows[2] = dict(rows[1])
    pq.write_table(pa.Table.from_pylist(rows, schema=NORMALIZED_MBO_SCHEMA), source)
    _write_tape(tmp_path, source, rows, mutate=lambda t: t.__setitem__(1, dict(t[0])))
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "FAIL"
    assert result["checks"]["duckdb_aggregates"] == "PASS"
    assert "field=source_row_index" in result["error"]


def test_duckdb_volume_mismatch_detected(tmp_path):
    source, rows = _write_source(tmp_path)
    _write_tape(tmp_path, source, rows, mutate=lambda t: t[1].update(size=8))
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "FAIL"
    assert "DuckDB aggregate mismatch" in result["error"]
    assert "trade_volume" in result["error"]


@pytest.mark.parametrize("key,value", [
    ("destiny.source.sha256", "0"*64),
    ("destiny.source.path", "normalized/wrong.parquet"),
    ("destiny.trade_count", "04"),
    ("destiny.trade_volume", "1"),
    ("destiny.contract_version", "2.0.0"),
    ("destiny.generator.git_commit", "short"),
    ("destiny.generated_at_utc", "2026-12-02T08:00:00"),
    ("destiny.source.row_count", None),
])
def test_invalid_lineage_rejected(tmp_path, key, value):
    source, rows = _write_source(tmp_path)
    _write_tape(tmp_path, source, rows, metadata_changes={key: value})
    assert q.qualify_partition(tmp_path, CONTRACT, DAY)["status"] == "FAIL"


def test_expected_commit_optional_not_current_checkout(tmp_path):
    source, rows = _write_source(tmp_path)
    _write_tape(tmp_path, source, rows)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY, expected_commit="b"*40)
    assert result["status"] == "FAIL"
    assert "Unexpected generator Git commit" in result["error"]


def test_mtime_only_change_is_diagnostic(tmp_path):
    source, rows = _write_source(tmp_path)
    _write_tape(tmp_path, source, rows)
    st = source.stat()
    os.utime(source, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "PASS", result
    assert not result["source_mtime_matches"]


def test_nontrade_source_identity_checked(tmp_path):
    source, rows = _write_source(tmp_path, wrong_identity=True)
    _write_tape(tmp_path, source, rows)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "FAIL"
    assert "Source partition identity mismatch" in result["error"]


def test_schema_drift(tmp_path):
    source, rows = _write_source(tmp_path)
    schema = TRADES_SCHEMA.set(0, pa.field("ts_event", pa.int64(), nullable=False))
    _write_tape(tmp_path, source, rows, schema=schema)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "FAIL"
    assert "schema mismatch" in result["error"]


def test_missing_or_symlink_tape(tmp_path):
    source, rows = _write_source(tmp_path)
    assert q.qualify_partition(tmp_path, CONTRACT, DAY)["status"] == "FAIL"
    dest = partition_path("trades", CONTRACT, DAY, tmp_path)
    dest.parent.mkdir(parents=True)
    dest.symlink_to(source)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "FAIL"
    assert "Symlink" in result["error"]


def test_changed_snapshot_after_sql_is_not_qualified(tmp_path, monkeypatch):
    source, rows = _write_source(tmp_path)
    dest = _write_tape(tmp_path, source, rows)
    real = q._compare_rows

    def change(*args, **kwargs):
        result = real(*args, **kwargs)
        st = dest.stat()
        os.utime(dest, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
        return result

    monkeypatch.setattr(q, "_compare_rows", change)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY)
    assert result["status"] == "FAIL"
    assert "snapshots_unchanged" not in result["checks"]


def test_cli_reports_pass_and_refuses_overwrite(tmp_path, monkeypatch, capsys):
    source, rows = _write_source(tmp_path)
    _write_tape(tmp_path, source, rows)
    relative = "audits/qualification/trades/canary.json"
    monkeypatch.setattr(sys, "argv", ["qualify_trades.py", "--data-root", str(tmp_path),
                        "--contract", CONTRACT, "--date", DAY, "--output", relative])
    assert q.main() == 0
    payload = json.loads(capsys.readouterr().out)
    path = tmp_path / relative
    assert json.loads(path.read_text()) == payload
    assert payload["status"] == "PASS"
    with pytest.raises(FileExistsError):
        q.main()
    assert not list(tmp_path.rglob("*.tmp"))


def test_cli_failure_nonzero_and_no_implicit_output(tmp_path, monkeypatch, capsys):
    _write_source(tmp_path)
    monkeypatch.setattr(sys, "argv", ["qualify_trades.py", "--data-root", str(tmp_path),
                        "--contract", CONTRACT, "--date", DAY])
    assert q.main() == 2
    assert json.loads(capsys.readouterr().out)["status"] == "FAIL"
    assert not (tmp_path / "audits").exists()


@pytest.mark.parametrize("output", ["normalized/canary.json", "audits/qualification/trades/../bad.json"])
def test_audit_output_restricted(tmp_path, output):
    with pytest.raises(ValueError):
        q._audit_output(tmp_path, output)


def test_qualifier_accepts_actual_generator_output(tmp_path, monkeypatch):
    import importlib
    from DestinyResearch.data.common.lineage import GeneratorIdentity

    builder = importlib.import_module("DestinyResearch.data.derived.build_trades")
    monkeypatch.setattr(builder, "resolve_git_identity",
                        lambda *a, **k: GeneratorIdentity("1.0.0", COMMIT))
    _write_source(tmp_path)
    built = builder.build_trades_partition(CONTRACT, DAY, data_root=tmp_path, batch_size=2)
    result = q.qualify_partition(tmp_path, CONTRACT, DAY, batch_size=3, expected_commit=COMMIT)
    assert result["status"] == "PASS", result
    expected = {"trade_count": built.trade_count, "trade_volume": built.trade_volume,
                **built.quality_counters}
    assert result["duckdb_tape"] == expected
    assert result["source_sha256"] == built.source_sha256
