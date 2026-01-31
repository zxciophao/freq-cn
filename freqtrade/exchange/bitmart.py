"""Bitmart exchange subclass"""

import logging

from freqtrade.exchange import Exchange
from freqtrade.exchange.exchange_types import FtHas


logger = logging.getLogger(__name__)


class Bitmart(Exchange):
    """
    Bitmart exchange class. Contains adjustments needed for Freqtrade to work
    中文：比特币交易所课堂。包含 Freqtrade 工作所需的调整
    with this exchange.
    中文：通过这次交流。
    """

    _ft_has: FtHas = {
        "stoploss_on_exchange": False,  # Bitmart API does not support stoploss orders
        # Bitmart API不支持止损单
        "ohlcv_candle_limit": 200,
        "trades_has_history": False,  # Endpoint doesn't seem to support pagination
        # 端点似乎不支持分页
    }
