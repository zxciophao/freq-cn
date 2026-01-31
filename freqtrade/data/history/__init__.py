"""
Handle historic data (ohlcv).
中文：处理历史数据（ohlcv）。

Includes:
中文：包括：
* load data for a pair (or a list of pairs) from disk
中文：* 从磁盘加载一对（或一对列表）的数据
* download data from exchange and store to disk
中文：* 从交易所下载数据并存储到磁盘
"""

# flake8: noqa: F401
# 薄片8：I：F401
from .datahandlers import get_datahandler
from .history_utils import (
    convert_trades_to_ohlcv,
    download_data_main,
    get_timerange,
    load_data,
    load_pair_history,
    refresh_backtest_ohlcv_data,
    refresh_backtest_trades_data,
    refresh_data,
    validate_backtest_data,
)
