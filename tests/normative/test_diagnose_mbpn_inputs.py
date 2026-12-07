"""RD.1.E diagnostics: canonical synthetic files, no market-data dependency."""
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "validation"))

from DestinyResearch.data.paths import partition_path, product_config
from ingestion.schema import Action, Flags, NormFlags, NORMALIZED_MBO_SCHEMA, Side, UNDEF_PRICE
from diagnose_mbpn_inputs import diagnose, scan_partition

CONTRACT, DAY = "ESZ25", "2025-10-01"
LAST = int(Flags.F_LAST)


def event(action, oid=1, price=100, size=10, *, side=Side.BID, iid=10,
          pid=1, flags=LAST, norm=0):
    return dict(action=action, order_id=oid, price=price, size=size, side=side,
                instrument_id=iid, publisher_id=pid, flags=flags, norm_flags=norm)


def write_mbo(root, events, contract=CONTRACT, day=DAY, row_group_size=2):
    product = "ES"
    path = partition_path("mbo", contract, day, root)
    path.parent.mkdir(parents=True, exist_ok=True)
    records = [
        dict(ts_event=i+1, ts_recv=i+1, venue=product_config(product)["exchange"],
             product=product, contract=contract, sequence=i+1, subsequence=0, **row)
        for i, row in enumerate(events)
    ]
    table = pa.Table.from_pylist(records, schema=NORMALIZED_MBO_SCHEMA)
    pq.write_table(table, path, row_group_size=row_group_size)
    return path


def test_order_identity_and_shadow_anomalies(tmp_path):
    path = write_mbo(tmp_path, [
        event(Action.ADD), event(Action.CANCEL, price=0, size=3),
        event(Action.CANCEL, price=101, size=2),
        event(Action.ADD, price=105, norm=int(NormFlags.N_VALIDATION_ANOMALY)),
        event(Action.CANCEL, price=105, size=11),
        event(Action.CANCEL, price=0),
        event(Action.MODIFY, oid=2, price=0),
        event(Action.CANCEL, oid=2, price=0),
    ])
    before = path.read_bytes(), path.stat().st_mtime_ns
    report = scan_partition(tmp_path, CONTRACT, DAY, batch_size=1)
    f = report["findings"]
    assert report["rows"] == 8
    assert f["cancel_zero_price"] == 3
    assert f["cancel_zero_price_nonzero_order"] == 1
    assert f["cancel_zero_price_at_zero_order"] == 1
    assert f["cancel_zero_price_unknown_order"] == 1
    assert f["cancel_nonzero_price_mismatch"] == 1
    assert f["duplicate_active_add"] == f["cancel_size_overrun"] == 1
    assert f["cancel_unknown_order"] == f["modify_unknown_order"] == 1
    assert f["validation_anomaly"] == 1
    assert report["examples"]["cancel_zero_price_nonzero_order"][0]["source_row_index"] == 1
    assert report["peak_shadow_active_orders"] == 1
    assert (path.read_bytes(), path.stat().st_mtime_ns) == before
    assert list(tmp_path.rglob("*.parquet")) == [path]
    # The diagnostic must not depend on batch or row-group boundaries.
    other = scan_partition(tmp_path, CONTRACT, DAY, batch_size=7)
    assert {k: v for k, v in report.items() if k != "elapsed_seconds"} == {
        k: v for k, v in other.items() if k != "elapsed_seconds"}


def test_group_boundaries_and_book_identity(tmp_path):
    write_mbo(tmp_path, [
        event(Action.ADD, flags=int(Flags.F_SNAPSHOT)),
        event(Action.ADD, pid=2),
        event(Action.TRADE, flags=LAST),
        event(Action.ADD, iid=11, flags=0),
    ])
    report = scan_partition(tmp_path, CONTRACT, DAY, batch_size=1)
    f = report["findings"]
    assert f["mixed_book_group"] == f["mixed_snapshot_group"] == 1
    assert f["terminal_rows"] == 2
    assert f["unterminated_physical_group"] == f["unterminated_book_groups"] == 1
    assert report["pending_books"] == [[11, 1]]
    assert report["unterminated_physical_rows"] == 1
    assert len(report["books"]) == 3
    assert f["duplicate_active_add"] == 0


def test_tob_clear_and_informational_actions(tmp_path):
    tob = LAST | int(Flags.F_TOB)
    write_mbo(tmp_path, [
        event(Action.ADD), event(Action.ADD, side=Side.ASK),
        event(Action.ADD, oid=0, flags=tob),
        event(Action.ADD, oid=0, price=UNDEF_PRICE, size=0, side=Side.ASK, flags=tob),
        event(Action.TRADE), event(Action.FILL),
        event(Action.ADD, oid=1),
        event(Action.CLEAR, side=Side.NONE, price=0, size=0),
        event(Action.ADD, oid=1, flags=LAST | int(Flags.F_MBP)),
        event(Action.MODIFY, flags=tob),
    ])
    report = scan_partition(tmp_path, CONTRACT, DAY)
    assert report["findings"]["duplicate_active_add"] == 0
    assert report["findings"]["tob_non_add_control"] == 1
    assert report["flags"]["F_TOB"] == 3
    assert report["flagged_actions"]["F_TOB"] == {"ADD": 2, "MODIFY": 1}
    assert report["flags"]["F_MBP"] == 1
    assert report["peak_shadow_active_orders"] == 2


def test_empty_missing_and_invalid_files(tmp_path):
    path = write_mbo(tmp_path, [])
    keys = [(CONTRACT, DAY), (CONTRACT, "2025-10-02")]
    result = diagnose(tmp_path, keys)
    assert result["status"] == "INCOMPLETE"
    assert result["summary"]["scanned"] == 1
    assert result["partitions"][0]["rows"] == 0
    assert result["partitions"][0]["findings"]["unterminated_book_groups"] == 0
    assert len(result["errors"]) == 1
    assert diagnose(tmp_path, keys[:1])["status"] == "COMPLETE"
    path.write_bytes(b"not parquet")
    assert diagnose(tmp_path, keys[:1])["status"] == "INCOMPLETE"


def test_invalid_scope(tmp_path):
    with pytest.raises(ValueError):
        diagnose(tmp_path, [(CONTRACT, DAY), (CONTRACT, "20251001")])
    with pytest.raises(ValueError):
        diagnose(tmp_path, [(CONTRACT, DAY)], batch_size=0)

def test_wrong_partition_identity_is_not_silently_accepted(tmp_path):
    path = write_mbo(tmp_path, [event(Action.ADD)])
    table = pq.read_table(path, partitioning=None)
    i = table.schema.get_field_index("contract")
    wrong = pa.array(["ESH26"], type=NORMALIZED_MBO_SCHEMA.field("contract").type)
    pq.write_table(table.set_column(i, NORMALIZED_MBO_SCHEMA.field("contract"), wrong), path)
    result = diagnose(tmp_path, [(CONTRACT, DAY)])
    assert result["status"] == "INCOMPLETE"
    assert "Partition identity mismatch" in result["errors"][0]["error"]
