"""Independent reference and staged OHLCV validation on synthetic tapes."""
from datetime import date
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from DestinyResearch.data.common.lineage import GeneratorIdentity
from DestinyResearch.data.derived.ohlcv_aggregation import AggregationStatistics, CountVolume
from DestinyResearch.data.derived.ohlcv_metadata import TapeDependency, TapeSourceLineage, ohlcv_footer_metadata
from DestinyResearch.data.derived.ohlcv_validation import (
    OHLCVIntegrityError, OHLCVSourceIntegrityError, ValidationSource, validate_staged_ohlcv,
)
from DestinyResearch.data.derived.schemas import OHLCV_SCHEMA, TRADES_SCHEMA
from datetime import datetime, timezone

DAY = "2025-10-01"
D = (date(2025, 10, 1) - date(1970, 1, 1)).days * 86_400_000_000_000
S = 1_000_000_000


def _fixture():
    # Two tapes with equal event times, nonmonotone event order, a late print,
    # an unqualified receive clock, and an excluded snapshot.
    deps = []
    sources = []
    populations = [
        [(D+4, 10, 2, "ASK", D+S, 0),
         (D+1, -3, 1, "NONE", 0, 0),
         (D+7, 99, 3, "BID", D+7, 32)],
        [(D+1, 7, 2, "BID", D+1, 0),
         (D+S, 8, 1, "ASK", D+S, 0)],
    ]
    for day, rows in zip(("2025-10-01", "2025-10-02"), populations):
        label = day.replace("-", "")
        path = ("derived/trades/provider=databento/venue=CME/product=ES/"
                f"contract=ESZ25/year=2025/month=10/ESZ25_{label}_trades.parquet")
        dep = TapeDependency("databento", "CME", "ES", "ESZ25", day, path,
                             "b"*64, 100, 1, len(rows), "1.0.0", "1.0.0", "1.0.0")
        deps.append(dep)
        data = [dict(ts_event=e, ts_recv=r, price=p, size=q, side=s,
                     order_id=0, flags=f, norm_flags=0, sequence=0, subsequence=0,
                     publisher_id=1, instrument_id=2, source_row_index=i)
                for i, (e,p,q,s,r,f) in enumerate(rows)]
        table = pa.Table.from_pylist(data, schema=TRADES_SCHEMA)
        sources.append(ValidationSource(
            TapeSourceLineage(dep, len(rows), sum(row[2] for row in rows)),
            table.to_batches(max_chunksize=1)))
    stats = AggregationStatistics(
        scanned=CountVolume(5, 9), target=CountVolume(5, 9),
        eligible=CountVolume(4, 6), excluded=CountVolume(1, 3),
        by_reason=(("undefined_price", CountVolume()), ("zero_size", CountVolume()),
                   ("snapshot", CountVolume(1, 3))),
        late=CountVolume(1, 2), n_unreliable_ts_recv=1, source_count=2)
    rows = [
        dict(ts_start=D, ts_end=D+S, open=-3, high=10, low=-3, close=10,
             volume=5, n_trades=3, vwap=6, price_size_sum=Decimal(31),
             buy_volume=2, sell_volume=2, unknown_volume=1, max_ts_recv=D+S,
             n_late_trades=1, late_volume=2, n_unreliable_ts_recv=1),
        dict(ts_start=D+S, ts_end=D+2*S, open=8, high=8, low=8, close=8,
             volume=1, n_trades=1, vwap=8, price_size_sum=Decimal(8),
             buy_volume=0, sell_volume=1, unknown_volume=0, max_ts_recv=D+S,
             n_late_trades=0, late_volume=0, n_unreliable_ts_recv=0),
    ]
    metadata = ohlcv_footer_metadata(
        contract="ESZ25", utc_date=DAY, interval="1s", dependencies=deps,
        generator=GeneratorIdentity("1.0.0", "a"*40), stats=stats,
        bar_count=2, generated_at_utc=datetime(2026,12,3,tzinfo=timezone.utc))
    return sources, rows, metadata


def _write(path, rows, metadata):
    pq.write_table(pa.Table.from_pylist(rows, schema=OHLCV_SCHEMA).replace_schema_metadata(metadata),
                   path, compression="zstd", row_group_size=1, write_page_checksum=True)


def _validate(sources, path, metadata, batch_size=1):
    return validate_staged_ohlcv(sources, path, contract="ESZ25", utc_date=DAY,
                                  interval="1s", expected_metadata=metadata, batch_size=batch_size)


@pytest.mark.parametrize("batch_size", [1, 2, 100000])
@pytest.mark.parametrize("reverse", [False, True])
def test_exact_readback(tmp_path, batch_size, reverse):
    sources, rows, metadata = _fixture()
    path = tmp_path / "staged.parquet"
    _write(path, rows, metadata)
    if reverse:
        sources.reverse()
    assert _validate(sources, path, metadata, batch_size).bar_count == 2


@pytest.mark.parametrize("name", OHLCV_SCHEMA.names)
def test_mutation_detected_in_every_field(tmp_path, name):
    sources, rows, metadata = _fixture()
    rows[0][name] += 1
    path = tmp_path / "staged.parquet"
    _write(path, rows, metadata)
    with pytest.raises(OHLCVIntegrityError, match=name):
        _validate(sources, path, metadata)


@pytest.mark.parametrize("fault", ["swap", "duplicate", "omit", "extra", "metadata", "corrupt"])
def test_staged_integrity_faults(tmp_path, fault):
    sources, rows, metadata = _fixture()
    path = tmp_path / "staged.parquet"
    actual = dict(metadata)
    if fault == "swap":
        rows.reverse()
    elif fault == "duplicate":
        rows[1] = rows[0]
    elif fault == "omit":
        rows.pop()
    elif fault == "extra":
        rows.append(rows[0])
    elif fault == "metadata":
        actual["destiny.generator.git_commit"] = "c"*40
    _write(path, rows, actual)
    if fault == "corrupt":
        path.write_bytes(b"not parquet")
    with pytest.raises(OHLCVIntegrityError):
        _validate(sources, path, metadata)


def test_source_footer_volume_mismatch(tmp_path):
    from dataclasses import replace
    sources, rows, metadata = _fixture()
    sources[0] = replace(sources[0], lineage=replace(sources[0].lineage, trade_volume=100))
    path = tmp_path / "staged.parquet"
    _write(path, rows, metadata)
    with pytest.raises(OHLCVSourceIntegrityError, match="own footer"):
        _validate(sources, path, metadata)


def test_incomplete_reference_dependency_set(tmp_path):
    sources, rows, metadata = _fixture()
    path = tmp_path / "staged.parquet"
    _write(path, rows, metadata)
    with pytest.raises(OHLCVSourceIntegrityError):
        _validate(sources[:1], path, metadata)
