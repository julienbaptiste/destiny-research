"""Physical schemas for derived market data.

Trades Only V1 inherits canonical MBO field definitions, but its order and
membership are explicit. The independent normative test freezes all field
types and nullability so upstream changes cannot pass qualification silently.
"""
from typing import Final

import pyarrow as pa

from ingestion.schema import NORMALIZED_MBO_SCHEMA


TRADES_SCHEMA_VERSION: Final[str] = "1.0.0"
TRADES_CONTRACT_VERSION: Final[str] = "1.0.0"

# The order is normative (RD.1.B.1), not the physical MBO column order.
TRADE_SOURCE_FIELDS: Final[tuple[str, ...]] = (
    "ts_event",
    "ts_recv",
    "price",
    "size",
    "side",
    "order_id",
    "flags",
    "norm_flags",
    "sequence",
    "subsequence",
    "publisher_id",
    "instrument_id",
)

TRADES_SCHEMA: Final[pa.Schema] = pa.schema([
    *(NORMALIZED_MBO_SCHEMA.field(name) for name in TRADE_SOURCE_FIELDS),
    pa.field("source_row_index", pa.uint64(), nullable=False),
])
