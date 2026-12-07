"""RD.2.A: bounded replay of one canonical MBO partition into MBP-N V1.

The legacy engine remains the sole owner of order and price-level mutations.
This module guards its inputs and extracts depth/provenance without changing
legacy behavior. Operational planning is deliberately outside this module.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from itertools import islice
from typing import Iterator

import pyarrow as pa
import pyarrow.parquet as pq

from DestinyResearch.data.paths import product_config, product_from_contract
from ingestion.schema import (
    Action, Flags, NormFlags, Side, NORMALIZED_MBO_SCHEMA,
    FIXED_PRICE_SCALE, UNDEF_PRICE,
)
from reconstruction.build_mbp1 import MBP1_SCHEMA, Market, _apply_book

DEPTHS = (1, 5, 10)
SCHEMA_VERSION = "1.0.0"
CONTRACT_VERSION = "1.0.0"
GENERATOR_VERSION = "1.0.0"
MAX_U32 = (1 << 32) - 1
SCALE = float(FIXED_PRICE_SCALE)
LAST, TOB, SNAPSHOT, MBP = map(int, (
    Flags.F_LAST, Flags.F_TOB, Flags.F_SNAPSHOT, Flags.F_MBP,
))
ANOMALY = int(NormFlags.N_VALIDATION_ANOMALY)
ACTIONS = frozenset((Action.ADD, Action.CANCEL, Action.MODIFY, Action.CLEAR,
                     Action.TRADE, Action.FILL, Action.NONE))
COLUMNS = NORMALIZED_MBO_SCHEMA.names


class MBPNInputError(ValueError):
    """The source cannot be represented under the MBP-N V1 contract."""


def check_depth(depth: int) -> int:
    if type(depth) is not int or depth not in DEPTHS:
        raise ValueError(f"Supported MBP-N depths: {DEPTHS}")
    return depth


def mbpn_schema(depth: int) -> pa.Schema:
    check_depth(depth)
    prefix = list(MBP1_SCHEMA)[:8] + [
        pa.field("source_row_index", pa.uint64(), nullable=False),
        pa.field("instrument_id", pa.uint32(), nullable=False),
        pa.field("publisher_id", pa.uint16(), nullable=False),
        pa.field("norm_flags", pa.uint16(), nullable=False),
        pa.field("group_flags", pa.uint8(), nullable=False),
        pa.field("group_norm_flags", pa.uint16(), nullable=False),
        pa.field("bid_depth_limited", pa.bool_(), nullable=False),
        pa.field("ask_depth_limited", pa.bool_(), nullable=False),
    ]
    for rank in range(depth):
        for name, dtype in (("bid_px", pa.float64()), ("ask_px", pa.float64()),
                            ("bid_sz", pa.uint32()), ("ask_sz", pa.uint32()),
                            ("bid_ct", pa.uint32()), ("ask_ct", pa.uint32())):
            prefix.append(pa.field(f"{name}_{rank:02d}", dtype, nullable=True))
    return pa.schema(prefix)


@dataclass
class ReplayStats:
    source_rows: int = 0
    snapshots: int = 0
    action_rows: Counter = field(default_factory=Counter)
    raw_flags: Counter = field(default_factory=Counter)
    raw_norm_flags: Counter = field(default_factory=Counter)
    quality: Counter = field(default_factory=Counter)

    def counters(self) -> dict[str, int]:
        """Stable, flat integer counters; count rows, groups and snapshots separately."""
        result = {f"action.{action}": self.action_rows[action] for action in sorted(ACTIONS)}
        for enum, raw, prefix in ((Flags, self.raw_flags, "flag"),
                                  (NormFlags, self.raw_norm_flags, "norm_flag")):
            for bit in enum:
                result[f"{prefix}.{bit.name}"] = sum(
                    n for value, n in raw.items() if value & int(bit))
        for name in ("terminal_groups", "snapshot_only_groups", "orphan_cancel",
                     "orphan_modify", "unspecified_price_cancel", "anomaly_rows",
                     "anomaly_groups", "bid_depth_limited_snapshots",
                     "ask_depth_limited_snapshots", "crossed_snapshots", "locked_snapshots"):
            result[name] = self.quality[name]
        return result


def _fail(index: int, message: str):
    raise MBPNInputError(f"source_row_index={index}: {message}")


def _check_level(book, side, price, index):
    # Only the touched price levels can change. Check them even below depth N.
    level = book._get_level(price, side)
    if level is not None and not (
        level.orders and 0 < level.size <= MAX_U32 and
        0 <= level.count <= MAX_U32 and level.count <= len(level.orders)
    ):
        _fail(index, "invalid aggregate level or uint32 overflow")


def _guarded_apply(market, restricted, stats, *, action, side, price, size,
                   oid, flags, iid, pid, spread, index):
    book = market._books[iid][pid]
    key = (iid, pid)
    if flags & MBP:
        _fail(index, "F_MBP input unsupported in V1")
    if action not in ACTIONS or side not in (Side.BID, Side.ASK, Side.NONE):
        _fail(index, "unknown action or side")
    if action not in Action.BOOK_ACTIONS:
        return False
    if action == Action.CLEAR:
        restricted.pop(key, None)
        return _apply_book(market, action, side, price, size, oid, flags, iid, pid)
    if side not in Side.ORDER_SIDES:
        _fail(index, "invalid resting side")

    if flags & TOB:
        if price != UNDEF_PRICE:
            if action != Action.ADD:
                _fail(index, "unsupported F_TOB state action")
            if size == 0:
                _fail(index, "zero-size F_TOB quote")
        restricted.setdefault(key, set()).add(side)
        changed = _apply_book(market, action, side, price, size, oid, flags, iid, pid)
        if price != UNDEF_PRICE:
            _check_level(book, side, price, index)
        return changed

    if oid == 0:
        _fail(index, "invalid ordinary order id")
    old = book.orders_by_id.get((oid, side))
    old_price = old.price if old is not None else None
    if old is not None and book._get_level(old_price, side) is None:
        _fail(index, "active order has no price level")
    if action in (Action.ADD, Action.MODIFY):
        if price == UNDEF_PRICE or (not spread and price <= 0) or size == 0:
            _fail(index, "invalid ordinary ADD/MODIFY price or size")
        if action == Action.ADD and old is not None:
            _fail(index, "duplicate active ADD")
        if action == Action.MODIFY and old is None:
            stats.quality["orphan_modify"] += 1
    elif action == Action.CANCEL:
        if old is None:
            # Unknown-order CANCEL can carry zero quantity in a canonical
            # anomaly row; it remains a counted no-op, not an invented order.
            stats.quality["orphan_cancel"] += 1
        else:
            if price != 0 and price != old_price:
                _fail(index, "nonzero CANCEL price mismatch")
            if size == 0 or size > old.size:
                _fail(index, "invalid CANCEL size or residual overrun")
            if price == 0 and old_price != 0:
                stats.quality["unspecified_price_cancel"] += 1
            price = old_price
    # Use the shared transition, with the resolved price only in MBP-N.
    changed = _apply_book(market, action, side, price, size, oid, flags, iid, pid)
    if old_price is not None:
        _check_level(book, side, old_price, index)
    if action in (Action.ADD, Action.MODIFY) or old is not None:
        _check_level(book, side, price, index)
    return changed


def _top_values(book, depth, stats, limited, index):
    # SortedDict keeps price order incrementally; only N values per side
    # are visited here, without sorting or discarding deeper state.
    bids = list(islice(reversed(book.bids.values()), depth))
    asks = list(islice(book.offers.values(), depth))
    if bids and asks:
        if bids[0].price > asks[0].price:
            stats.quality["crossed_snapshots"] += 1
        elif bids[0].price == asks[0].price:
            stats.quality["locked_snapshots"] += 1
    if Side.BID in limited:
        stats.quality["bid_depth_limited_snapshots"] += 1
    if Side.ASK in limited:
        stats.quality["ask_depth_limited_snapshots"] += 1

    def prices(levels):
        values = [level.price / SCALE for level in levels]
        if len(set(values)) != len(values):
            _fail(index, "float64 collapsed distinct occupied levels")
        return values

    bp, ap = prices(bids), prices(asks)
    result = []
    for rank in range(depth):
        b = bids[rank] if rank < len(bids) else None
        a = asks[rank] if rank < len(asks) else None
        result.extend((bp[rank] if b else None, ap[rank] if a else None,
                       b.size if b else None, a.size if a else None,
                       b.count if b else None, a.count if a else None))
    return result


def iter_mbpn_batches(parquet: pq.ParquetFile, *, contract: str, depth: int,
                      stats: ReplayStats, read_batch_size: int = 100_000,
                      write_batch_size: int = 20_000) -> Iterator[pa.RecordBatch]:
    """Replay physical order, yielding bounded column-oriented Arrow batches.

    A consumer must exhaust the iterator and stage output: a late invalid
    event or missing F_LAST can invalidate all previously yielded batches.
    """
    schema = mbpn_schema(depth)
    if any(type(n) is not int or n <= 0 for n in (read_batch_size, write_batch_size)):
        raise ValueError("Batch sizes must be positive integers")
    if stats.source_rows or stats.snapshots or stats.action_rows or stats.quality:
        raise ValueError("ReplayStats must be fresh")
    if not parquet.schema_arrow.equals(NORMALIZED_MBO_SCHEMA, check_metadata=False):
        raise MBPNInputError("Unexpected canonical MBO schema")
    product = product_from_contract(contract)
    venue = product_config(product)["exchange"]
    spread = "_CAL_" in contract
    market = Market()
    restricted = {}
    buffers = [[] for _ in schema]
    group_key = group_start = None
    group_flags = group_norm = 0
    group_snapshot = eligible = False

    def flush():
        batch = pa.RecordBatch.from_arrays(
            [pa.array(values, type=field.type) for values, field in zip(buffers, schema)],
            schema=schema)
        for values in buffers:
            values.clear()
        return batch

    for batch in parquet.iter_batches(batch_size=read_batch_size, columns=COLUMNS):
        if any(col.null_count for col in batch.columns):
            _fail(stats.source_rows, "null in canonical source")
        for (ts_event, ts_recv, v, p, c, action, side, price, size, oid,
             flags, norm, seq, subseq, pid, iid) in zip(
                *(batch.column(name).to_pylist() for name in COLUMNS)):
            index = stats.source_rows
            stats.source_rows += 1
            if (v, p, c) != (venue, product, contract):
                _fail(index, "partition identity mismatch")
            if ts_event == 0 or ts_recv == 0:
                _fail(index, "zero canonical timestamp")
            key = (iid, pid)
            snapshot = bool(flags & SNAPSHOT)
            if group_key is None:
                group_key, group_start, group_snapshot = key, index, snapshot
            elif group_key != key or group_snapshot != snapshot:
                _fail(index, f"mixed book or snapshot group starting at {group_start}")
            group_flags |= flags
            group_norm |= norm
            stats.action_rows[action] += 1
            stats.raw_flags[flags] += 1
            stats.raw_norm_flags[norm] += 1
            if norm & ANOMALY:
                stats.quality["anomaly_rows"] += 1
            changed = _guarded_apply(
                market, restricted, stats, action=action, side=side, price=price,
                size=size, oid=oid, flags=flags, iid=iid, pid=pid, spread=spread,
                index=index)
            eligible |= not snapshot and (changed or action in (Action.TRADE, Action.FILL))
            if not flags & LAST:
                continue
            stats.quality["terminal_groups"] += 1
            if snapshot:
                stats.quality["snapshot_only_groups"] += 1
            if group_norm & ANOMALY:
                stats.quality["anomaly_groups"] += 1
            if not snapshot and eligible:
                limited = restricted.get(key, ())
                values = (ts_event, ts_recv, action, side, price / SCALE, flags,
                          seq, subseq, index, iid, pid, norm, group_flags, group_norm,
                          Side.BID in limited, Side.ASK in limited)
                for buf, value in zip(buffers, (*values, *_top_values(
                        market._books[iid][pid], depth, stats, limited, index))):
                    buf.append(value)
                stats.snapshots += 1
                if len(buffers[0]) >= write_batch_size:
                    yield flush()
            group_key = group_start = None
            group_flags = group_norm = 0
            eligible = False
    if group_key is not None:
        _fail(group_start, "unterminated F_LAST group")
    if stats.source_rows != parquet.metadata.num_rows:
        raise MBPNInputError("MBO footer row count mismatch")
    if buffers[0]:
        yield flush()
