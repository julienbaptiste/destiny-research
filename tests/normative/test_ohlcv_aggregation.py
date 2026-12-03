"""Independent OHLCV aggregation fixtures and exact arithmetic edge cases."""
from dataclasses import replace
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction

import pyarrow as pa
import pytest

from DestinyResearch.data.derived.ohlcv_aggregation import (
    CountVolume, TradeBatchSource, _Bucket, aggregate_ohlcv, round_vwap,
)
from DestinyResearch.data.derived.schemas import OHLCV_SCHEMA, TRADES_SCHEMA
from ingestion.schema import Flags, NormFlags, UNDEF_PRICE


DAY = "2025-10-01"
D = (date(2025, 10, 1) - date(1970, 1, 1)).days * 86_400_000_000_000
S = 1_000_000_000


def trade(event, price, size, side="BID", *, recv=None, flags=0, norm=0, idx=0):
    return dict(ts_event=D+event, ts_recv=D+event if recv is None else recv,
                price=price, size=size, side=side, order_id=0, flags=flags,
                norm_flags=norm, sequence=0, subsequence=0, publisher_id=1,
                instrument_id=2, source_row_index=idx)


def table(rows):
    # Explicit dictionary construction preserves the canonical int8 index type.
    arrays = []
    for field in TRADES_SCHEMA:
        values = [row[field.name] for row in rows]
        if field.name == "side":
            arr = pa.array(values, type=pa.string()).dictionary_encode()
            arr = pa.DictionaryArray.from_arrays(arr.indices.cast(pa.int8()), arr.dictionary)
        else:
            arr = pa.array(values, type=field.type)
        arrays.append(arr)
    return pa.Table.from_arrays(arrays, schema=TRADES_SCHEMA)


def source(rows, physical=DAY, *, contract="ESZ25", batch_size=100_000, mbo_rows=None):
    rows = [dict(row, source_row_index=i*2) for i, row in enumerate(rows)]
    batches = table(rows).to_batches(max_chunksize=batch_size)
    return TradeBatchSource(contract, physical, len(rows), batches, mbo_rows)


def oracle(rows_by_day, seconds, *, capture=True):
    """Small, intentionally non-streaming reference: sort each bar's prints.

    Use Fraction's exact half-even round rather than the production helper.
    """
    grouped = {}
    for physical, rows in rows_by_day:
        for i, row in enumerate(rows):
            event = row["ts_event"]
            if not D <= event < D+86400*S:
                continue
            if row["price"] == 2**63-1 or not row["size"] or row["flags"] & 0x20:
                continue
            start = event // (seconds*S) * seconds*S
            grouped.setdefault(start, []).append((event, physical, i*2, row))
    result = []
    for start, group in sorted(grouped.items()):
        group.sort(key=lambda x: x[:3])
        prints = [item[3] for item in group]
        end = start+seconds*S
        prices = [p["price"] for p in prints]
        volume = sum(p["size"] for p in prints)
        numerator = sum(p["price"]*p["size"] for p in prints)
        valid = [p for p in prints if capture and p["ts_recv"] != 0
                 and p["ts_recv"] >= p["ts_event"] and not p["flags"] & 8]
        late = [p for p in valid if p["ts_recv"] >= end]
        result.append(dict(
            ts_start=start, ts_end=end, open=prices[0], high=max(prices),
            low=min(prices), close=prices[-1], volume=volume, n_trades=len(prints),
            vwap=round(Fraction(numerator, volume)), price_size_sum=Decimal(numerator),
            buy_volume=sum(p["size"] for p in prints if p["side"] == "BID"),
            sell_volume=sum(p["size"] for p in prints if p["side"] == "ASK"),
            unknown_volume=sum(p["size"] for p in prints if p["side"] == "NONE"),
            max_ts_recv=max(p["ts_recv"] for p in prints), n_late_trades=len(late),
            late_volume=sum(p["size"] for p in late), n_unreliable_ts_recv=len(prints)-len(valid)))
    return result


def population():
    # Physical row order deliberately differs from event time. Cross-tape ties,
    # nonmonotone receive time, anomalous flags, excluded and out-of-day rows.
    a = [
        trade(S-1, 10, 2, "ASK", recv=D+S),
        trade(10, -5, 1, "NONE", recv=0),
        trade(10, 0, 3, "BID", flags=int(Flags.F_MAYBE_BAD_BOOK)),
        trade(10, 7, 4, "ASK", recv=D+9),
        trade(S, 11, 5, "BID", flags=int(Flags.F_BAD_TS_RECV), recv=D+10*S),
        trade(4*S, -9, 2, "NONE", norm=int(NormFlags.N_COARSE_TS)),
        trade(-1, 200, 8),
        trade(86_400*S, 201, 9),
        trade(20, UNDEF_PRICE, 4, flags=int(Flags.F_SNAPSHOT)),
        trade(21, 20, 0, flags=int(Flags.F_SNAPSHOT)),
        trade(22, 30, 3, flags=int(Flags.F_SNAPSHOT)),
        trade(23, UNDEF_PRICE, 0),
    ]
    b = [
        trade(10, -8, 2, "BID", recv=D+S+1,
              norm=int(NormFlags.N_INFERRED_SIDE)),
        trade(S-1, 12, 1, "NONE"),
        trade(90*S, 99, 2, "ASK"),
    ]
    return [("2025-10-01", a), ("2025-10-02", b)]


@pytest.mark.parametrize("seconds", [1, 60, 90, 86400])
@pytest.mark.parametrize("batch_size", [1, 3, 100000])
@pytest.mark.parametrize("reverse", [False, True])
def test_exact_all_fields_multiple_sources(seconds, batch_size, reverse):
    rows = population()
    inputs = [source(events, physical, batch_size=batch_size) for physical, events in rows]
    if reverse:
        inputs.reverse()
    result = aggregate_ohlcv("ESZ25", DAY, seconds, inputs)
    assert result.bars.schema.equals(OHLCV_SCHEMA, check_metadata=True)
    assert result.bars.to_pylist() == oracle(rows, seconds)
    stats = result.stats
    assert stats.scanned == CountVolume(15, 46)
    assert stats.target == CountVolume(13, 29)
    assert stats.excluded == CountVolume(4, 7)
    assert stats.eligible == CountVolume(9, 22)
    assert dict(stats.by_reason) == {
        "undefined_price": CountVolume(2, 4),
        "zero_size": CountVolume(2, 0),
        "snapshot": CountVolume(3, 7),
    }
    bars = result.bars.to_pylist()
    assert stats.late == CountVolume(sum(b["n_late_trades"] for b in bars),
                                    sum(b["late_volume"] for b in bars))
    assert stats.n_unreliable_ts_recv == 3
    assert stats.source_count == 2


def test_hkex_emission_is_not_capture_reception():
    rows = [trade(1, 15, 2, recv=D+2*S), trade(2, 16, 3, "ASK", recv=D+3*S)]
    result = aggregate_ohlcv("HSIG26", DAY, "1s", [source(rows, contract="HSIG26")])
    assert result.bars.to_pylist() == oracle([(DAY, rows)], 1, capture=False)
    assert result.stats.late == CountVolume()
    assert result.stats.n_unreliable_ts_recv == 2


@pytest.mark.parametrize("num,den,expected", [
    (1, 2, 0), (3, 2, 2), (5, 2, 2), (7, 2, 4),
    (-1, 2, 0), (-3, 2, -2), (-5, 2, -2), (-7, 2, -4),
    (2, 3, 1), (-2, 3, -1), (10**35+1, 3, round(Fraction(10**35+1, 3))),
])
def test_half_even(num, den, expected):
    assert round_vwap(num, den) == expected


def test_wide_exact_numerator_and_low_decimal_context():
    # One price*size term already exceeds signed and unsigned 64-bit bounds.
    rows = [trade(0, 2**63-2, 2**32-1), trade(1, -(2**63), 2**32-2)]
    with localcontext() as ctx:
        ctx.prec = 6
        result = aggregate_ohlcv("ESZ25", DAY, "1s", [source(rows)])
    assert result.bars.to_pylist() == oracle([(DAY, rows)], 1)
    one = aggregate_ohlcv("ESZ25", DAY, "1s", [source(rows[:1])])
    assert one.bars["price_size_sum"][0].as_py() == Decimal((2**63-2)*(2**32-1))


@pytest.mark.parametrize("attribute,value,error", [
    ("numerator", 10**38, "decimal128"), ("numerator", -(10**38), "decimal128"),
    ("volume", 2**64, "uint64"), ("n_trades", 2**64, "uint64"),
])
def test_final_overflow(attribute, value, error):
    # Inject extreme accumulated states rather than allocate billions of rows.
    key = (D, 1, 1)
    bucket = _Bucket(key, key, 1, 1, 1, 1, volume=1, n_trades=1, numerator=1,
                     buy_volume=1)
    setattr(bucket, attribute, value)
    with pytest.raises(OverflowError, match=error):
        bucket.finish(D, D+S)


def test_signed_intermediate_may_cancel():
    key = (D, 1, 1)
    bucket = _Bucket(key, key, 1, 1, 1, 1, volume=1, n_trades=1, numerator=1,
                     buy_volume=1)
    # A range check at each addition would be dependent on traversal order.
    # Final representability, rather than a transient partial sum, is normative.
    bucket.numerator += 10**38
    bucket.numerator -= 10**38
    assert bucket.finish(D, D+S)[9] == Decimal(1)


@pytest.mark.parametrize("rows", [[], [trade(1, UNDEF_PRICE, 5)], [trade(-1, 5, 1)]])
def test_sparse_empty_output(rows):
    result = aggregate_ohlcv("ESZ25", DAY, "1s", [source(rows)])
    assert result.bars.num_rows == 0
    assert result.bars.schema.equals(OHLCV_SCHEMA)
    assert result.stats.eligible == CountVolume()


def test_rollup_exact_but_late_counters_not_additive():
    rows = [trade(1, -3, 1, recv=D+S), trade(S+1, 2, 2, "ASK"),
            trade(2*S, 4, 3, "NONE")]
    fine = aggregate_ohlcv("ESZ25", DAY, "1s", [source(rows)]).bars.to_pylist()
    coarse = aggregate_ohlcv("ESZ25", DAY, "1m", [source(rows)]).bars.to_pylist()[0]
    for key in ("volume", "n_trades", "price_size_sum", "buy_volume",
                "sell_volume", "unknown_volume"):
        assert coarse[key] == sum(row[key] for row in fine)
    assert coarse["open"] == fine[0]["open"]
    assert coarse["close"] == fine[-1]["close"]
    assert coarse["high"] == max(row["high"] for row in fine)
    assert coarse["low"] == min(row["low"] for row in fine)
    assert sum(row["n_late_trades"] for row in fine) == 1
    assert coarse["n_late_trades"] == 0


def test_duplicate_missing_and_foreign_dependencies():
    a = source([trade(1, 1, 1)])
    with pytest.raises(ValueError, match="Duplicate"):
        aggregate_ohlcv("ESZ25", DAY, "1s", [a, a])
    with pytest.raises(ValueError, match="dependencies required"):
        aggregate_ohlcv("ESZ25", DAY, "1s", [])
    with pytest.raises(ValueError, match="mix contracts"):
        aggregate_ohlcv("ESZ25", DAY, "1s", [replace(a, contract="ESH26")])


@pytest.mark.parametrize("declared", [0, 2])
def test_footer_count_mismatch(declared):
    a = replace(source([trade(1, 1, 1)]), row_count=declared)
    with pytest.raises(ValueError, match="row"):
        aggregate_ohlcv("ESZ25", DAY, "1s", [a])


def test_noncanonical_side_and_null_outside_target_day():
    for value, error in [("OTHER", "Noncanonical side"), (None, "Null|Logical null")]:
        rows = [trade(-1, 1, 1, value)]
        with pytest.raises(ValueError, match=error):
            aggregate_ohlcv("ESZ25", DAY, "1s", [source(rows)])


def test_logical_dictionary_null():
    batch = table([trade(1, 2, 1)]).to_batches()[0]
    cols = list(batch.columns)
    cols[TRADES_SCHEMA.get_field_index("side")] = pa.DictionaryArray.from_arrays(
        pa.array([0], type=pa.int8()), pa.array([None], type=pa.string()))
    broken = pa.RecordBatch.from_arrays(cols, schema=TRADES_SCHEMA)
    with pytest.raises(ValueError, match="Logical null"):
        aggregate_ohlcv("ESZ25", DAY, 1, [TradeBatchSource("ESZ25", DAY, 1, [broken])])


def test_schema_drift_and_null_required_field():
    batch = table([trade(-1, 2, 1)]).to_batches()[0]
    wrong = batch.select(["ts_event"])
    with pytest.raises(ValueError, match="schema"):
        aggregate_ohlcv("ESZ25", DAY, 1, [TradeBatchSource("ESZ25", DAY, 1, [wrong])])
    row = trade(-1, 2, 1)
    row["sequence"] = None
    with pytest.raises(ValueError, match="Null"):
        aggregate_ohlcv("ESZ25", DAY, 1, [source([row])])


def test_indices_strict_across_batches_and_upstream_bound():
    a = table([trade(2, 1, 1, idx=5)]).to_batches()[0]
    b = table([trade(1, 2, 1, idx=4)]).to_batches()[0]
    with pytest.raises(ValueError, match="strictly increasing"):
        aggregate_ohlcv("ESZ25", DAY, 1, [TradeBatchSource("ESZ25", DAY, 2, [a, b])])
    with pytest.raises(ValueError, match="upstream MBO"):
        aggregate_ohlcv("ESZ25", DAY, 1, [TradeBatchSource("ESZ25", DAY, 1, [a], 5)])


def test_unrepresentable_event_day_and_target():
    row = trade(0, 1, 1)
    row["ts_event"] = 2**64-1
    with pytest.raises(OverflowError, match="exclusive end"):
        aggregate_ohlcv("ESZ25", DAY, "1s", [source([row])])
    with pytest.raises(OverflowError, match="UTC day"):
        aggregate_ohlcv("ESZ25", "1969-12-31", "1s", [source([])])


def test_dictionary_order_and_streaming_one_pass():
    a = table([trade(1, 1, 1, "ASK", idx=1), trade(2, 2, 1, "BID", idx=2)])
    b = table([trade(3, 3, 1, "BID", idx=3), trade(4, 4, 1, "ASK", idx=4)])
    def batches():
        yield from a.to_batches()
        yield from b.to_batches()
    result = aggregate_ohlcv("ESZ25", DAY, "1s",
                             [TradeBatchSource("ESZ25", DAY, 4, batches())])
    row = result.bars.to_pylist()[0]
    assert (row["open"], row["close"], row["buy_volume"], row["sell_volume"]) == (1, 4, 2, 2)


@pytest.mark.parametrize("seed", [17, 91, 20261203])
@pytest.mark.parametrize("seconds", [1, 60, 90, 86400])
@pytest.mark.parametrize("contract", ["ESZ25", "HSIG26"])
def test_seeded_randomized_differential(seed, seconds, contract):
    """Compare all fields and counters to the independent scalar sort oracle."""
    import random

    rng = random.Random(seed)
    populations = []
    # Repeat timestamps across tapes, including exact bucket/day boundaries.
    offsets = [-1, 0, 1, S-1, S, S+1, 60*S-1, 60*S,
               90*S, 86400*S-1, 86400*S]
    for physical in ("2025-09-30", DAY, "2025-10-02"):
        rows = []
        for _ in range(400):
            event = rng.choice(offsets) if rng.random() < 0.6 else rng.randrange(86400*S)
            price = rng.choice([-(2**63), -7, -1, 0, 1, 9, 2**63-2, UNDEF_PRICE])
            size = rng.choice([0, 1, 2, 5, 2**32-1])
            flags = rng.choice([0, 0, 0, 4, 8, 32, 40, 128, 255])
            recv = rng.choice([0, D+event-1, D+event, D+event+S, D+event+90*S])
            rows.append(trade(event, price, size, rng.choice(["BID", "ASK", "NONE"]),
                              recv=recv, flags=flags, norm=rng.choice([0, 4, 16, 32])))
        populations.append((physical, rows))
    expected = oracle(populations, seconds, capture=contract == "ESZ25")
    all_rows = [row for _, rows in populations for row in rows]
    target = [row for row in all_rows if D <= row["ts_event"] < D+86400*S]
    reasons = {
        "undefined_price": lambda row: row["price"] == 2**63-1,
        "zero_size": lambda row: row["size"] == 0,
        "snapshot": lambda row: bool(row["flags"] & 32),
    }
    excluded = [row for row in target if any(fn(row) for fn in reasons.values())]

    def count_volume(rows):
        return CountVolume(len(rows), sum(row["size"] for row in rows))

    expected_reasons = {name: count_volume([row for row in target if fn(row)])
                        for name, fn in reasons.items()}
    for batch_size, order in [(7, [2, 0, 1]), (257, [1, 2, 0]), (100000, [0, 1, 2])]:
        inputs = [source(populations[i][1], populations[i][0], contract=contract,
                         batch_size=batch_size) for i in order]
        result = aggregate_ohlcv(contract, DAY, seconds, inputs)
        assert result.bars.to_pylist() == expected
        assert result.stats.scanned == count_volume(all_rows)
        assert result.stats.target == count_volume(target)
        assert result.stats.excluded == count_volume(excluded)
        assert dict(result.stats.by_reason) == expected_reasons
        assert result.stats.eligible == CountVolume(
            sum(row["n_trades"] for row in expected), sum(row["volume"] for row in expected))
        assert result.stats.late == CountVolume(
            sum(row["n_late_trades"] for row in expected), sum(row["late_volume"] for row in expected))
        assert result.stats.n_unreliable_ts_recv == sum(
            row["n_unreliable_ts_recv"] for row in expected)


def test_full_utc_day_maximum_bucket_cardinality():
    """Exercise all 86400 states with reverse event order and bounded batches."""
    def batches():
        for offset in range(0, 86400, 4096):
            rows = [trade((86399-i)*S, -3, 2, "BID", idx=i)
                    for i in range(offset, min(offset+4096, 86400))]
            yield from table(rows).to_batches()

    result = aggregate_ohlcv("ESZ25", DAY, "1s", [
        TradeBatchSource("ESZ25", DAY, 86400, batches(), 86400)])
    assert result.bars.num_rows == 86400
    assert result.bars["ts_start"].to_pylist() == list(range(D, D+86400*S, S))
    assert result.bars["ts_end"].to_pylist() == list(range(D+S, D+86401*S, S))
    for name in ("open", "high", "low", "close", "vwap"):
        assert result.bars[name].to_pylist() == [-3]*86400
    assert result.bars["price_size_sum"].to_pylist() == [Decimal(-6)]*86400
    assert result.bars["volume"].to_pylist() == [2]*86400
    assert result.bars["n_trades"].to_pylist() == [1]*86400
    assert result.stats.eligible == CountVolume(86400, 172800)
    assert result.stats.late == CountVolume()
    assert result.stats.n_unreliable_ts_recv == 0
