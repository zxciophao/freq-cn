"""Lbank exchange subclass"""

import logging

from freqtrade.exchange import Exchange
from freqtrade.exchange.exchange_types import FtHas


logger = logging.getLogger(__name__)


class Lbank(Exchange):
    """
    Lbank exchange class. Contains adjustments needed for Freqtrade to work
    中文：Lbank交换班。包含 Freqtrade 工作所需的调整
    with this exchange.
    中文：通过这次交流。
    """

    _ft_has: FtHas = {
        "ohlcv_candle_limit": 1998,  # lower than the allowed 2000 to avoid current_candle issue
        # 低于允许的 2000 以避免 current_candle 问题
        "trades_has_history": False,
    }
