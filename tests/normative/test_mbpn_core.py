"""RD.2.A: independent depth oracle, legacy parity and failure atomicity."""
from collections import defaultdict
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from DestinyResearch.data.derived import build_mbpn as builder
from DestinyResearch.data.derived.mbpn_core import (
    DEPTHS, MAX_U32, MBPNInputError, ReplayStats, iter_mbpn_batches, mbpn_schema,
)
from DestinyResearch.data.common.lineage import GeneratorIdentity
from ingestion.schema import Action, Flags, NormFlags, Side, UNDEF_PRICE
from reconstruction.build_mbp1 import MBP1_SCHEMA, reconstruct_day
from test_diagnose_mbpn_inputs import CONTRACT, DAY, event, write_mbo
from test_normative_fixtures import _ALL_CASES, execute_fixture

LAST = int(Flags.F_LAST)
SNAP = int(Flags.F_SNAPSHOT)
TOB = int(Flags.F_TOB)
ANOMALY = int(NormFlags.N_VALIDATION_ANOMALY)


def replay(path, depth, contract=CONTRACT, read=2, write=3):
    stats = ReplayStats()
    with pq.ParquetFile(path) as source:
        table = pa.Table.from_batches(list(iter_mbpn_batches(
            source, contract=contract, depth=depth, stats=stats,
            read_batch_size=read, write_batch_size=write)), schema=mbpn_schema(depth))
    return table, stats


def independent_ordinary_oracle(events, depth):
    """Deliberately slow small-fixture oracle: recompute sums by price from orders."""
    books = defaultdict(dict)
    expected = []
    eligible = False
    for i, row in enumerate(events):
        book = books[row["instrument_id"], row["publisher_id"]]
        action, side = row["action"], row["side"]
        key = (row["order_id"], side)
        price, size = row["price"], row["size"]
        if action in ("ADD", "MODIFY"):
            book[key] = (price, size)
        elif action == "CANCEL" and key in book:
            resting, quantity = book[key]
            if quantity <= size:
                del book[key]
            else:
                book[key] = (resting, quantity-size)
        elif action == "CLEAR":
            book.clear()
        if not row["flags"] & SNAP and action != "NONE":
            eligible = True
        if not row["flags"] & LAST:
            continue
        if eligible and not row["flags"] & SNAP:
            out = {"source_row_index": i}
            for side, prefix in (("BID", "bid"), ("ASK", "ask")):
                levels = defaultdict(list)
                for (_, resting_side), (p, s) in book.items():
                    if resting_side == side:
                        levels[p].append(s)
                prices = sorted(levels, reverse=side == "BID")
                for rank in range(depth):
                    p = prices[rank] if rank < len(prices) else None
                    out[f"{prefix}_px_{rank:02d}"] = None if p is None else p/1e9
                    out[f"{prefix}_sz_{rank:02d}"] = None if p is None else sum(levels[p])
                    out[f"{prefix}_ct_{rank:02d}"] = None if p is None else len(levels[p])
            expected.append(out)
        eligible = False
    return expected


def deep_events():
    events = [event("ADD", oid=i+1, price=100-i, size=i+2)
              for i in range(12)]
    events += [event("ADD", oid=100+i, price=110+i, size=i+1, side=Side.ASK)
               for i in range(12)]
    events += [
        event("ADD", oid=99, price=100, size=7),  # same-price aggregation
        event("MODIFY", oid=12, price=89, size=15),  # deep-only mutation
        event("CANCEL", oid=1, price=100, size=1),
        event("CANCEL", oid=1, price=100, size=1),
        event("CANCEL", oid=99, price=100, size=7),  # rank promotion
        event("MODIFY", oid=12, price=101, size=2),
        event("TRADE", oid=0, flags=0, side=Side.ASK, norm=ANOMALY),
        event("FILL", oid=12, flags=0, price=101, size=1),
        event("CANCEL", oid=12, price=101, size=1),
        event("TRADE", oid=0, pid=2, side=Side.NONE),  # isolated publisher
        event("NONE", oid=0, side=Side.NONE),
        event("CLEAR", oid=0, side=Side.NONE, price=0, size=0),
    ]
    return events


@pytest.mark.parametrize("depth", DEPTHS)
def test_independent_deep_oracle_and_batch_invariance(tmp_path, depth):
    events = deep_events()
    path = write_mbo(tmp_path, events)
    table, stats = replay(path, depth, read=1, write=2)
    oracle = independent_ordinary_oracle(events, depth)
    assert table.select(list(oracle[0])).to_pylist() == oracle
    assert table.equals(replay(path, depth, read=17, write=19)[0])
    assert len(table.schema) == 16+6*depth
    rows = table.to_pylist()
    assert rows[-3]["group_norm_flags"] == ANOMALY
    assert rows[-3]["norm_flags"] == 0
    assert rows[-2]["publisher_id"] == 2 and rows[-2]["bid_px_00"] is None
    assert rows[-1]["bid_px_00"] is None
    assert stats.counters()["anomaly_rows"] == stats.counters()["anomaly_groups"] == 1


def test_exact_projections_and_legacy(tmp_path):
    path = write_mbo(tmp_path, deep_events())
    legacy = tmp_path / "legacy.parquet"
    reconstruct_day(path, legacy, "ES", CONTRACT)
    reference = pq.read_table(legacy)
    tables = [replay(path, d)[0] for d in DEPTHS]
    for table in tables:
        assert table.select(MBP1_SCHEMA.names).equals(reference)
    assert tables[2].select(tables[1].schema.names).equals(tables[1])
    assert tables[2].select(tables[0].schema.names).equals(tables[0])


@pytest.mark.parametrize("case", _ALL_CASES, ids=lambda c: c["id"])
def test_all_existing_provider_fixtures_l1_parity(case, tmp_path, monkeypatch):
    execute_fixture(case, tmp_path, monkeypatch)
    legacy = pq.read_table(tmp_path / f"{case['id']}_mbp1.parquet")
    source = tmp_path / f"{case['id']}_mbo.parquet"
    for depth in DEPTHS:
        table, _ = replay(source, depth, case["session"]["contract"], read=1, write=2)
        assert table.select(MBP1_SCHEMA.names).equals(legacy)


def test_tob_recovery_and_orphan_policies(tmp_path):
    path = write_mbo(tmp_path, [
        event("ADD", flags=SNAP|LAST),
        event("ADD", oid=0, price=102, size=7, flags=TOB|LAST),
        event("ADD", oid=2, price=99),
        event("CANCEL", oid=0, price=UNDEF_PRICE, size=0, flags=TOB|LAST),
        event("CANCEL", oid=99, price=0, size=0, norm=ANOMALY),
        event("MODIFY", oid=3, price=101, size=4),
        event("CANCEL", oid=3, price=0, size=1),
        event("CLEAR", side=Side.NONE, oid=0, price=0, size=0),
    ])
    table, stats = replay(path, 5)
    rows = table.to_pylist()
    assert len(rows) == 7
    assert rows[0]["bid_px_00"] == 102/1e9 and rows[0]["bid_ct_00"] == 0
    assert rows[0]["bid_px_01"] is None
    assert rows[1]["bid_px_01"] == 99/1e9
    assert all(r["bid_depth_limited"] for r in rows[:-1])
    assert not rows[-1]["bid_depth_limited"]
    assert rows[2]["bid_px_00"] is None
    assert rows[5]["bid_sz_00"] == 3 and rows[5]["price"] == 0
    assert stats.counters()["orphan_cancel"] == stats.counters()["orphan_modify"] == 1
    assert stats.counters()["unspecified_price_cancel"] == 1
    assert stats.counters()["snapshot_only_groups"] == 1


def test_zero_negative_spread_prices(tmp_path):
    contract = "ES_CAL_Z25H26"
    path = write_mbo(tmp_path, [
        event("ADD", price=0), event("ADD", oid=2, price=-100),
        event("CANCEL", price=0, size=5), event("CANCEL", price=0, size=5),
    ], contract=contract)
    table, stats = replay(path, 5, contract)
    assert table["bid_px_00"].to_pylist() == [0, 0, 0, -100/1e9]
    assert stats.counters()["unspecified_price_cancel"] == 0


@pytest.mark.parametrize("events,match", [
    ([event("ADD"), event("ADD")], "duplicate active"),
    ([event("ADD"), event("CANCEL", price=101)], "price mismatch"),
    ([event("ADD"), event("CANCEL", size=11)], "overrun"),
    ([event("ADD", size=0)], "price or size"),
    ([event("ADD", side=Side.NONE)], "resting side"),
    ([event("ADD", price=0)], "price or size"),
    ([event("ADD", flags=LAST|int(Flags.F_MBP))], "F_MBP"),
    ([event("MODIFY", flags=LAST|TOB)], "F_TOB"),
    ([event("ADD", flags=0), event("ADD", pid=2)], "mixed book"),
    ([event("ADD", flags=SNAP), event("ADD", oid=2)], "mixed book or snapshot"),
    ([event("ADD"), event("ADD", oid=2, flags=0)], "unterminated"),
    ([event("ADD", size=MAX_U32), event("ADD", oid=2, size=1)], "overflow"),
    ([event("ADD", price=10**18), event("ADD", oid=2, price=10**18+1)],
     "collapsed distinct"),
])
def test_bad_inputs_block(events, match, tmp_path):
    path = write_mbo(tmp_path, events)
    with pytest.raises(MBPNInputError, match=match):
        replay(path, 5, read=1, write=1)


@pytest.fixture
def qualified(monkeypatch):
    monkeypatch.setattr(builder, "_identity", lambda: GeneratorIdentity("1.0.0", "a"*40))


@pytest.mark.parametrize("events", [[], [event("CLEAR", side=Side.NONE, price=0, size=0, oid=0)],
                                    deep_events()])
def test_staged_build_and_lineage(tmp_path, qualified, events):
    source = write_mbo(tmp_path, events)
    before = source.read_bytes()
    result = builder.build_mbpn_partition(CONTRACT, DAY, 5, data_root=tmp_path,
                                          read_batch_size=2, write_batch_size=3)
    import hashlib
    assert result.source_sha256 == hashlib.sha256(before).hexdigest()
    assert source.read_bytes() == before
    assert "reconstructed/depth=5/" in str(result.destination_path)
    assert pq.read_table(result.destination_path, partitioning=None).equals(replay(source, 5)[0],
                                                                              check_metadata=False)
    footer = pq.ParquetFile(result.destination_path).metadata.metadata
    assert footer[b"destiny.depth"] == b"5"
    assert footer[b"destiny.source.row_count"] == str(len(events)).encode()
    assert footer[b"destiny.snapshot_count"] == str(result.snapshots).encode()
    with pytest.raises(FileExistsError):
        builder.build_mbpn_partition(CONTRACT, DAY, 5, data_root=tmp_path)


def test_late_failure_preserves_existing_destination(tmp_path, qualified):
    write_mbo(tmp_path, [event("ADD")])
    result = builder.build_mbpn_partition(CONTRACT, DAY, 1, data_root=tmp_path)
    target = result.destination_path
    before = target.read_bytes()
    write_mbo(tmp_path, [event("ADD"), event("ADD", oid=2, flags=0)])
    with pytest.raises(MBPNInputError, match="unterminated"):
        builder.build_mbpn_partition(CONTRACT, DAY, 1, data_root=tmp_path,
                                     overwrite=True, write_batch_size=1)
    assert target.read_bytes() == before
    assert list(target.parent.iterdir()) == [target]


def test_staged_validation_failure_preserves_existing_destination(tmp_path, qualified, monkeypatch):
    write_mbo(tmp_path, [event("ADD")])
    target = builder.build_mbpn_partition(CONTRACT, DAY, 10, data_root=tmp_path).destination_path
    before = target.read_bytes()
    validate = builder.validate_staged_mbpn

    def corrupt(source, path, **kwargs):
        table = pq.read_table(path, partitioning=None)
        i = table.schema.get_field_index("source_row_index")
        wrong = pa.array([999], type=pa.uint64())
        pq.write_table(table.set_column(i, table.schema.field(i), wrong), path)
        validate(source, path, **kwargs)

    monkeypatch.setattr(builder, "validate_staged_mbpn", corrupt)
    with pytest.raises(ValueError, match="validation"):
        builder.build_mbpn_partition(CONTRACT, DAY, 10, data_root=tmp_path, overwrite=True)
    assert target.read_bytes() == before
    assert list(target.parent.iterdir()) == [target]
