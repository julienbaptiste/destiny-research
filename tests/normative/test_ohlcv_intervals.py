"""Fixed UTC interval and boundary tests independent of exchange sessions."""
import pytest

from DestinyResearch.data.derived.intervals import BarInterval, parse_interval


@pytest.mark.parametrize("value,seconds,name", [
    (1, 1, "1s"), ("5s", 5, "5s"), ("60s", 60, "1m"), ("1m", 60, "1m"),
    ("90s", 90, "90s"), ("120s", 120, "2m"), ("60m", 3600, "1h"),
    ("3600s", 3600, "1h"), ("1440m", 86400, "1d"), ("24h", 86400, "1d"),
    ("86400s", 86400, "1d"), ("1d", 86400, "1d"), (86400, 86400, "1d"),
])
def test_interval_aliases(value, seconds, name):
    interval = parse_interval(value)
    assert interval.seconds == seconds
    assert interval.ns == seconds * 1_000_000_000
    assert interval.name == name
    assert parse_interval(name) == interval
    assert parse_interval(interval) is interval


@pytest.mark.parametrize("value", [0, -1, 7, 86401, "0s", "-1s", "7s", "7m",
                                    "2d", "86401s", "0.5s", "1.0s", "1ms",
                                    "1", "01s", " 1s", "1s ", "1S", "../1s",
                                    "1s\n", "１s", "999999999999s", ""])
def test_invalid_intervals(value):
    with pytest.raises(ValueError):
        parse_interval(value)


@pytest.mark.parametrize("value", [True, False, 1.0, None, [], b"1s"])
def test_invalid_interval_types(value):
    with pytest.raises(TypeError):
        parse_interval(value)


def test_constructor_cannot_bypass_validation():
    with pytest.raises(ValueError):
        BarInterval(7)
    with pytest.raises(TypeError):
        BarInterval(True)


def test_every_integer_divisor_and_canonical_roundtrip():
    for seconds in range(1, 86401):
        if 86400 % seconds == 0:
            interval = parse_interval(seconds)
            assert parse_interval(interval.name) == interval
            assert 86_400_000_000_000 % interval.ns == 0
        else:
            with pytest.raises(ValueError):
                parse_interval(seconds)


@pytest.mark.parametrize("value", ["1s", "1m", "90s", "1d"])
def test_bucket_boundaries(value):
    interval = parse_interval(value)
    width = interval.ns
    # Use an independently specified UTC midnight, far beyond float precision.
    midnight = 1_759_276_800_000_000_000
    assert midnight % 86_400_000_000_000 == 0
    assert interval.bucket_bounds(midnight - 1) == (midnight-width, midnight)
    assert interval.bucket_bounds(midnight) == (midnight, midnight+width)
    assert interval.bucket_bounds(midnight+width-1) == (midnight, midnight+width)
    assert interval.bucket_bounds(midnight+width) == (midnight+width, midnight+2*width)
    assert interval.bucket_bounds(0) == (0, width)


def test_uint64_timestamp_bounds():
    interval = parse_interval("1s")
    limit = 2**64 - 1
    last_end = (limit // 1_000_000_000) * 1_000_000_000
    assert interval.bucket_bounds(last_end-1) == (last_end-1_000_000_000, last_end)
    with pytest.raises(OverflowError):
        interval.bucket_bounds(last_end)
    with pytest.raises(ValueError):
        interval.bucket_bounds(limit+1)
    with pytest.raises(ValueError):
        interval.bucket_bounds(-1)
    with pytest.raises(TypeError):
        interval.bucket_bounds(True)
    with pytest.raises(TypeError):
        interval.bucket_bounds(1.0)
