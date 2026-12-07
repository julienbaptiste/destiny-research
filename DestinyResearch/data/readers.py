"""Native Arrow Parquet readers; no implicit front contract, sort or conversion."""
from __future__ import annotations

from collections.abc import Sequence

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from ingestion.research_windows import research_intervals
from ingestion.sessions import SessionInterval
from .derived.schemas import OHLCV_SCHEMA, TRADES_SCHEMA
from .derived.intervals import IntervalLike
from .filters import arrow_predicate
from .paths import Dataset, DateLike, RootLike, _layout_spec, parse_date, partition_files, partition_path, product_from_contract


def scan(
    dataset: Dataset, contract: str, *,
    date: DateLike | None = None,
    start: DateLike | None = None, end: DateLike | None = None,
    start_ns: int | None = None, end_ns: int | None = None,
    window: str | None = None, columns: Sequence[str] | None = None,
    batch_size: int = 100_000, data_root: RootLike = None,
    interval: IntervalLike | None = None, depth: int | None = None,
) -> pa.RecordBatchReader:
    """Stream selected Parquet rows using projection and predicate pushdown.

    Parameters
    ----------
    dataset : {"mbo", "mbp1", "trades", "ohlcv", "mbpn"}
        Implemented data product (see datasets()).
    contract : str
        Explicit canonical contract; no automatic roll or front selection.
    date : str or datetime.date, optional
        Select one physical file date (UTC bar date for OHLCV), not a trading date.
    start, end : str or datetime.date, optional
        Inclusive range of physical partition dates. Only existing files are
        selected; absent partitions are not assumed to be exchange closures.
    start_ns, end_ns : int, optional
        Absolute UTC bounds, both required if either is set. Events use the
        receive clock; OHLCV requires full bar containment.
        When no partition dates are supplied, search all available files for
        this contract. Filtering is half-open and uses integer nanoseconds.
    window : str, optional
        Union of named Research windows for the selected physical dates. Requires
        date or start/end. Window labels use the selected dates as local civil
        dates; OHLCV filters whole bars in the selected UTC files only.
        It is not a request
        for complete exchange trading-date coverage.
    columns : sequence of str, optional
        Projection; None reads all columns. The clock may be filtered even
        when it is not projected.
    batch_size : int, default 100000
        Maximum rows per Arrow batch; not an absolute memory limit.
    data_root : str or pathlib.Path, optional
        Override the configured data root.
    interval : str or int or BarInterval, optional
        Required for OHLCV; forbidden for event datasets. Aliases canonicalize.
    depth : int, optional
        Required for MBP-N (1, 5, 10); no legacy fallback. Other datasets reject it.

    Returns
    -------
    pyarrow.RecordBatchReader
        Native scanner reader. Close it (or use a with block) when done.
        No global chronological sort is performed; physical scan order is
        not a causal replay contract across files. Trades Only returns the
        canonical fields without partition-local lineage; source_row_index
        resets in each file. Use partition_lineage() for an explicit partition.
        OHLCV returns sparse final event-time bars, not a causal release schedule.
        Reading checks schema, not freshness or source-to-tape/bar parity.

    Raises
    ------
    ValueError
        Invalid scope, window, projection or inconsistent file schemas.
    FileNotFoundError
        No files found in the selected scope.

    Examples
    --------
    >>> with scan("mbo", "ESZ25", date="2025-10-01", columns=["price"]) as reader:
    ...     for batch in reader:
    ...         print(batch.num_rows)
    """
    spec = _layout_spec(dataset, interval, depth)
    product = product_from_contract(contract)
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if (start is None) != (end is None) or (start_ns is None) != (end_ns is None):
        raise ValueError("Provide both start/end and both start_ns/end_ns when used")
    if date is not None and start is not None:
        raise ValueError("Use date or start/end, not both")
    if date is None and start is None and start_ns is None:
        raise ValueError("A partition date/range or absolute UTC interval is required")
    if window is not None and date is None and start is None:
        raise ValueError("A Research window requires explicit partition dates")
    if date is not None:
        day = parse_date(date)
        path = partition_path(dataset, contract, day, data_root, interval=interval, depth=depth)
        selected = [(day, path)] if path.is_file() else []
    else:
        selected = partition_files(dataset, contract, data_root, interval=interval, depth=depth)
        if start is not None:
            lo, hi = parse_date(start), parse_date(end)
            if lo > hi:
                raise ValueError("start must be <= end")
            selected = [(d, p) for d, p in selected if lo <= d <= hi]
    if not selected:
        raise FileNotFoundError(f"No {dataset} partitions for {contract} in requested scope")
    absolute = SessionInterval(start_ns, end_ns) if start_ns is not None else None
    end_clock = "ts_end" if dataset == "ohlcv" else None
    predicate = arrow_predicate((absolute,), spec.clock, end_clock=end_clock) if absolute else None
    if window is not None:
        intervals = tuple(i for day, _ in selected for i in research_intervals(product, day, window))
        window_filter = arrow_predicate(intervals, spec.clock, end_clock=end_clock)
        predicate = window_filter if predicate is None else predicate & window_filter
    # Inspect only footers: reject schema drift instead of silently coercing.
    paths = [str(p) for _, p in selected]
    if dataset in ("trades", "ohlcv", "mbpn"):
        # Check even single-file reads against the canonical schema. Never
        # attach one partition's lineage metadata to a multi-file result.
        if dataset == "mbpn":
            from .derived.mbpn_core import mbpn_schema
            schema = mbpn_schema(depth)
        else:
            schema = TRADES_SCHEMA if dataset == "trades" else OHLCV_SCHEMA
        for path in paths:
            if not schema.equals(pq.read_schema(path), check_metadata=False):
                name = {"trades": "Trades Only", "ohlcv": "OHLCV", "mbpn": "MBP-N"}[dataset]
                raise ValueError(f"Inconsistent {name} Arrow schema: {path}")
    else:
        schema = pq.read_schema(paths[0])
        for path in paths[1:]:
            if not schema.equals(pq.read_schema(path), check_metadata=False):
                raise ValueError(f"Inconsistent Arrow schema: {path}")
    if columns is not None:
        if isinstance(columns, str) or not columns or len(set(columns)) != len(columns):
            raise ValueError("columns must be a nonempty sequence of unique names")
        missing = set(columns) - set(schema.names)
        if missing:
            raise ValueError(f"Unknown columns: {sorted(missing)}")
    if predicate is not None and schema.field(spec.clock).type != pa.uint64():
        raise ValueError("Dataset clock is not a canonical uint64 nanosecond field")
    source = ds.dataset(paths, format="parquet", schema=schema)
    # Bound readahead and avoid concurrent decompression of many fragments.
    scanner = source.scanner(columns=list(columns) if columns is not None else None,
                             filter=predicate, batch_size=batch_size,
                             batch_readahead=1, fragment_readahead=1, use_threads=False)
    return scanner.to_reader()


def read(
    dataset: Dataset, contract: str, *,
    date: DateLike | None = None,
    start: DateLike | None = None, end: DateLike | None = None,
    start_ns: int | None = None, end_ns: int | None = None,
    window: str | None = None, columns: Sequence[str] | None = None,
    batch_size: int = 100_000, data_root: RootLike = None,
    interval: IntervalLike | None = None, depth: int | None = None,
) -> pa.Table:
    """Materialize selected market data as an Arrow table.

    Parameters
    ----------
    dataset : {"mbo", "mbp1", "trades", "ohlcv", "mbpn"}
        Implemented data product (see datasets()).
    contract : str
        Explicit canonical contract; no automatic roll or front selection.
    date : str or datetime.date, optional
        Select one physical file date (UTC bar date for OHLCV), not a trading date.
    start, end : str or datetime.date, optional
        Inclusive range of physical partition dates. Only existing files are
        selected; absent partitions are not assumed to be exchange closures.
    start_ns, end_ns : int, optional
        Absolute UTC bounds, both required if either is set. Events use the
        receive clock; OHLCV requires full bar containment.
        When no partition dates are supplied, search all available files for
        this contract. Filtering is half-open and uses integer nanoseconds.
    window : str, optional
        Union of named Research windows for the selected physical dates. Requires
        date or start/end. Window labels use the selected dates as local civil
        dates; OHLCV filters whole bars in the selected UTC files only.
        It is not a request
        for complete exchange trading-date coverage.
    columns : sequence of str, optional
        Projection; None reads all columns. The clock may be filtered even
        when it is not projected.
    batch_size : int, default 100000
        Maximum rows per Arrow batch; not an absolute memory limit.
    data_root : str or pathlib.Path, optional
        Override the configured data root.
    interval : str or int or BarInterval, optional
        Required for OHLCV; forbidden for event datasets. Aliases canonicalize.
    depth : int, optional
        Required for MBP-N (1, 5, 10); no legacy fallback. Other datasets reject it.

    Returns
    -------
    pyarrow.Table
        All selected rows in memory; use scan() for large requests. Trades
        Only uses the canonical schema without partition-local metadata. A
        source_row_index is meaningful only with its physical partition and
        source revision; no automatic partition identifier is added.

    Examples
    --------
    >>> read("mbo", "ESZ25", date="2025-10-01", window="us",
    ...      columns=["ts_recv", "action", "price", "size"])
    """
    with scan(dataset, contract, date=date, start=start, end=end, start_ns=start_ns,
              end_ns=end_ns, window=window, columns=columns, batch_size=batch_size,
              data_root=data_root, interval=interval, depth=depth) as reader:
        return reader.read_all()
