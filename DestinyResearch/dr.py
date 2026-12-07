"""Public DestinyResearch API for notebooks and research scripts.

Implementation lives in dedicated modules. Internal modules must not import
this facade. Use help() or the docstring of an individual function to explore.
"""
from DestinyResearch.data.catalog import contracts, dates, datasets, products, windows
from DestinyResearch.data.readers import read, scan
from DestinyResearch.data.derived.planning import GenerationPlan, GenerationScope, plan_trades
from DestinyResearch.data.derived.execution import execute_trades_plan
from DestinyResearch.data.derived.ohlcv_planning import OHLCVPlan, plan_ohlcv
from DestinyResearch.data.derived.ohlcv_execution import execute_ohlcv_plan
from DestinyResearch.data.derived.reporting import GenerationReport
from DestinyResearch.data.derived.mbpn_planning import MBPNPlan, plan_mbpn
from DestinyResearch.data.derived.mbpn_execution import execute_mbpn_plan
from DestinyResearch.data.derived.mbpn_freshness import inspect_mbpn_partition
from DestinyResearch.data.paths import mbpn_partition_path
from DestinyResearch.data.contracts import get_front_contract, futures_month_codes
from DestinyResearch.data.liquidity import get_contract_liquidity
from DestinyResearch.data.roll import get_roll_schedule
from DestinyResearch.data.filters import filter_window, with_datetime
from DestinyResearch.analytics.statistics import get_contract_stats, get_product_stats, get_cross_market_summary
from DestinyResearch.tools.inventory import inventory, DataInventory
from DestinyResearch.tools.diagnostics import schema, partition_lineage, get_info, show_info, overview, help, to_df

__all__ = [
    "datasets", "products", "contracts", "dates", "windows",
    "read", "scan", "filter_window", "with_datetime",
    "get_front_contract", "get_roll_schedule", "get_contract_liquidity", "futures_month_codes",
    "get_contract_stats", "get_product_stats", "get_cross_market_summary",
    "inventory", "DataInventory", "plan_trades", "GenerationPlan", "GenerationScope",
    "execute_trades_plan", "GenerationReport",
    "plan_ohlcv", "execute_ohlcv_plan", "OHLCVPlan",
    "plan_mbpn", "execute_mbpn_plan", "MBPNPlan", "inspect_mbpn_partition", "mbpn_partition_path",
    "schema", "partition_lineage", "get_info", "show_info", "overview", "help", "to_df",
]
