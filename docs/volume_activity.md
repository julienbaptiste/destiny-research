# Volume and market activity V1 — descriptive primitives

The historical compute_volume and aggregate_volume_profiles remain unchanged.
They count canonical TRADE rows and MBO rows, not executed lots.

New code in features/volume.py:
- compute_trade_volume: exact integer half-open UTC event-time bins, eligible
  prints from Trades Only or rollups of aligned final OHLCV. Eligibility matches
  OHLCV V1: exclude undefined price, zero size, snapshot prints.
- compute_message_activity: count normalized MBO rows (including control and
  recovery), with explicit event or receive clock; not a count of exchange
  messages or organic order arrivals.
- compute_trade_size_stats: exact print-size histogram, not parent order size.
- aggregate_trade_volume_profiles: equal-session descriptive mean/sample std
  for additive fields, aligned by caller-supplied UTC session origins. Keep
  n_days and missing bins; std is not a confidence interval.

Scope must be explicit, aligned to the requested UTC bin width, contiguous
and <=24h. Process disjoint session segments separately. Caller must supply
one contract and complete, deduplicated source coverage including neighboring
physical partitions when required; do not prefilter trade tape by receive
time for event-time results. No fill of absent buckets. No claim of acquisition
completeness or causal availability. Rates use nominal full-bin duration.
Unknown aggressor side remains distinct. TVI excludes unknown-side volume
from its denominator and is null if known volume is zero. Signed volume uses
decimal128 to avoid signed overflow. Input source revision checks remain the
caller's responsibility; OHLCV duplicates within scope fail.

Arrow RecordBatchReader or Table inputs, bounded per-batch SQL aggregation,
integer accumulation and explicit histogram cap. No whole tick-data pandas
conversion. Pandas only for small session profiles. The new cross-day API
uses a distinct name to avoid breaking the historical API.

Tests: tests/normative/test_volume.py (synthetic exact fixture, boundary,
batch invariance, OHLCV parity, missing/invalid data and legacy regression).
Real-data canaries and existing pipeline regression suite remain operator gates.
No historical notebook output is promoted by this change.
