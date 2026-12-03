"""OHLCV reserved physical layout and legacy path non-regression."""
from datetime import date, datetime
from pathlib import Path

import pytest

import DestinyResearch as dr
from DestinyResearch.data.paths import (
    ohlcv_partition_path, partition_files, partition_path, product_dir,
)


@pytest.mark.parametrize("contract,day,identity,label", [
    ("ESZ25", "20251001", "provider=databento/venue=CME/product=ES", "20251001"),
    ("HSIG26", date(2026, 2, 2), "provider=HKEX/venue=HKEX/product=HSI", "20260202"),
    ("FESX_CAL_M25U25", "2025-05-30", "provider=databento/venue=EUREX/product=FESX", "20250530"),
])
def test_destination_layout(tmp_path, contract, day, identity, label):
    base = tmp_path / "derived/ohlcv/interval=1m" / identity
    expected = (base / f"contract={contract}" / f"year={label[:4]}" /
                f"month={label[4:6]}" / f"{contract}_{label}_ohlcv.parquet")
    assert ohlcv_partition_path(contract, day, "60s", tmp_path) == expected
    assert partition_path("ohlcv", contract, day, tmp_path, interval=60) == expected
    assert product_dir("ohlcv", identity.rsplit("=", 1)[1], tmp_path, interval="1m") == base
    assert not list(tmp_path.iterdir())


def test_discovery_is_interval_specific_and_sorted(tmp_path):
    first = ohlcv_partition_path("ESZ25", "2025-10-01", "1s", tmp_path)
    second = ohlcv_partition_path("ESZ25", "2025-10-02", "1s", tmp_path)
    other = ohlcv_partition_path("ESZ25", "2025-10-01", "1m", tmp_path)
    for path in (second, other, first):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    first.with_suffix(".parquet.tmp").touch()
    assert partition_files("ohlcv", "ESZ25", tmp_path, interval="1s") == [
        (date(2025, 10, 1), first), (date(2025, 10, 2), second)]
    assert partition_files("ohlcv", "ESZ25", tmp_path, interval="60s") == [
        (date(2025, 10, 1), other)]
    assert partition_files("ohlcv", "ESZ25", tmp_path, interval="1d") == []


def test_discovery_rejects_misplaced_date(tmp_path):
    canonical = ohlcv_partition_path("ESZ25", "2025-10-01", "1m", tmp_path)
    bad = canonical.parent.parent / "month=09" / canonical.name
    bad.parent.mkdir(parents=True)
    bad.touch()
    with pytest.raises(ValueError, match="path/date mismatch"):
        partition_files("ohlcv", "ESZ25", tmp_path, interval="1m")


@pytest.mark.parametrize("contract,day,error", [
    ("ES", "2025-10-01", ValueError), ("../ESZ25", "2025-10-01", ValueError),
    ("ESZ25", "2025-02-30", ValueError), ("ESZ25", datetime(2025, 10, 1), TypeError),
])
def test_invalid_partition_identity(tmp_path, contract, day, error):
    with pytest.raises(error):
        ohlcv_partition_path(contract, day, "1m", tmp_path)
    assert not list(tmp_path.iterdir())


def test_missing_or_misplaced_interval_fails(tmp_path):
    with pytest.raises(ValueError, match="explicit interval"):
        partition_path("ohlcv", "ESZ25", "20251001", tmp_path)
    with pytest.raises(ValueError, match="explicit interval"):
        partition_files("ohlcv", "ESZ25", tmp_path)
    with pytest.raises(ValueError, match="explicit interval"):
        product_dir("ohlcv", "ES", tmp_path)
    with pytest.raises(ValueError):
        ohlcv_partition_path("ESZ25", "20251001", "../1m", tmp_path)
    for dataset in ("mbo", "mbp1", "trades"):
        with pytest.raises(ValueError, match="only supported"):
            partition_path(dataset, "ESZ25", "20251001", tmp_path, interval="1s")
    assert not list(tmp_path.iterdir())


def test_legacy_paths_and_public_registry_are_unchanged(tmp_path):
    # Do not advertise OHLCV readers until the operator integration milestone.
    assert set(dr.datasets()) == {"mbo", "mbp1", "trades"}
    with pytest.raises(ValueError, match="Unknown dataset"):
        dr.read("ohlcv", "ESZ25", date="20251001", data_root=tmp_path)
    suffix = Path("provider=databento/venue=CME/product=ES/contract=ESZ25/year=2025/month=10")
    for dataset, layer in (("mbo", "normalized"), ("mbp1", "reconstructed"),
                           ("trades", "derived/trades")):
        path = tmp_path / layer / suffix / f"ESZ25_20251001_{dataset}.parquet"
        assert partition_path(dataset, "ESZ25", "20251001", tmp_path) == path
        assert partition_files(dataset, "ESZ25", tmp_path) == []
