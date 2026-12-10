"""Normative volume/activity V1 tests and frozen legacy compatibility check."""
import pandas as pd
import pyarrow as pa
import pytest

from DestinyResearch.features.volume import (
    aggregate_trade_volume_profiles, aggregate_volume_profiles,
    compute_message_activity, compute_trade_size_stats, compute_trade_volume,
    compute_volume,
)
from ingestion.schema import UNDEF_PRICE

S = 10**9
D = 1_760_054_400 * S  # Exact UTC midnight, large epoch value.


def tape():
    return pa.table({
        "ts_event": pa.array([D-1, D, D+S-1, D+S, D+S, D+S, D+S, D+2*S], type=pa.uint64()),
        "size": pa.array([99, 2, 5, 3, 0, 100, 8, 77], type=pa.uint32()),
        "price": pa.array([1, 1, 1, 1, 1, UNDEF_PRICE, 1, 1], type=pa.int64()),
        "flags": pa.array([0, 0, 0, 0, 0, 0, 32, 0], type=pa.uint8()),
        "side": pa.array(["BID", "BID", "ASK", "NONE", "BID", "ASK", "BID", "ASK"]).dictionary_encode(),
    })


def profile(data, **kwargs):
    return compute_trade_volume(data, start_ns=D, end_ns=D+2*S, interval="1s", **kwargs)


def test_exact_boundaries_direction_and_exclusions():
    rows = profile(tape()).to_pylist()
    assert [r["ts_start"] for r in rows] == [D, D+S]
    assert [r["n_trades"] for r in rows] == [2, 1]
    assert [r["volume"] for r in rows] == [7, 3]
    assert (rows[0]["buy_volume"], rows[0]["sell_volume"], rows[0]["unknown_volume"]) == (2, 5, 0)
    assert rows[0]["signed_volume"] == -3
    assert rows[0]["trade_volume_imbalance"] == pytest.approx(-3/7)
    assert rows[0]["average_trade_size"] == 3.5
    assert rows[0]["trade_intensity"] == 2
    assert rows[0]["volume_intensity"] == 7
    assert rows[1]["trade_volume_imbalance"] is None
    assert rows[1]["unknown_volume_fraction"] == 1


@pytest.mark.parametrize("batch_size", [1, 2, 8])
def test_streaming_batch_invariance(batch_size):
    table = tape()
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches(max_chunksize=batch_size))
    assert profile(reader).equals(profile(table))


def test_histogram_and_raw_message_activity():
    table = tape()
    histogram = compute_trade_size_stats(table, start_ns=D, end_ns=D+2*S)
    assert histogram.to_pylist() == [{"size": n, "n_trades": 1} for n in (2, 3, 5)]
    activity = compute_message_activity(table, start_ns=D, end_ns=D+2*S, interval="1s")
    assert activity["n_messages"].to_pylist() == [2, 4]
    with pytest.raises(ValueError, match="cardinality"):
        compute_trade_size_stats(table, start_ns=D, end_ns=D+2*S, max_distinct_sizes=1)


def test_ohlcv_parity_and_duplicates():
    # Independently specified exact source bars (eligible tape counts/sizes).
    values = {"ts_start": [D, D+S], "ts_end": [D+S, D+2*S],
              "n_trades": [2, 1], "volume": [7, 3], "buy_volume": [2, 0],
              "sell_volume": [5, 0], "unknown_volume": [0, 3]}
    bars = pa.table({k: pa.array(v, type=pa.uint64()) for k, v in values.items()})
    assert profile(bars, source="ohlcv", source_interval="1s").equals(profile(tape()))
    kwargs = dict(start_ns=D, end_ns=D+2*S, interval="2s")
    assert compute_trade_volume(bars, source="ohlcv", source_interval="1s", **kwargs).equals(
        compute_trade_volume(tape(), **kwargs))
    with pytest.raises(ValueError, match="Duplicate"):
        profile(pa.concat_tables([bars, bars]), source="ohlcv", source_interval="1s")


def test_sparse_and_invalid_inputs():
    assert profile(tape().slice(0, 0)).num_rows == 0
    assert profile(tape().slice(1, 1)).num_rows == 1
    with pytest.raises(ValueError, match="Missing column"):
        profile(tape().drop(["size"]))
    with pytest.raises(ValueError, match="aligned"):
        compute_trade_volume(tape(), start_ns=D+1, end_ns=D+2*S, interval="1s")
    invalid = tape().set_column(4, "side", pa.array(["INVALID"] * 8))
    with pytest.raises(ValueError, match="Noncanonical"):
        profile(invalid)


def test_cross_day_alignment_and_dispersion():
    first = profile(tape())
    second = first.slice(0, 1)
    # Shift second session by 1 day; only one bucket has observations.
    second = second.set_column(0, "ts_start", pa.array([D+86400*S], type=pa.uint64()))
    second = second.set_column(1, "ts_end", pa.array([D+86401*S], type=pa.uint64()))
    result = aggregate_trade_volume_profiles([(D, first), (D+86400*S, second)], interval="1s")
    assert result["n_days"].tolist() == [2, 1]
    assert result["volume_mean"].tolist() == [7, 3]
    assert result["volume_std"].iloc[0] == 0
    assert pd.isna(result["volume_std"].iloc[1])


def test_legacy_trade_count_and_profile_non_regression():
    # Frozen historical behavior: all MBO rows counted, only TRADE prints
    # counted as trades, and the original date-stripped output stays intact.
    table = pa.table({"ts_event": pa.array([D+S, D+2*S, D+3*S], type=pa.uint64()),
                      "action": ["ADD", "TRADE", "FILL"]})
    old = compute_volume(table, bin_minutes=30)
    assert old.columns.tolist() == ["time_bin", "n_trades", "n_events"]
    assert old["n_trades"].tolist() == [1]
    assert old["n_events"].tolist() == [3]
    aggregate = aggregate_volume_profiles([old, old])
    assert aggregate["n_trades_mean"].tolist() == [1.0]
    assert aggregate["n_trades_std"].tolist() == [0.0]
    assert aggregate["n_events_mean"].tolist() == [3.0]
    assert aggregate["n_days"].tolist() == [2]
