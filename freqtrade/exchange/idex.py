"""Idex exchange subclass"""

import logging

from freqtrade.exchange import Exchange
from freqtrade.exchange.exchange_types import FtHas


logger = logging.getLogger(__name__)


class Idex(Exchange):
    """
    Idex exchange class. Contains adjustments needed for Freqtrade to work
    中文：Idex 交换类。包含 Freqtrade 工作所需的调整
    with this exchange.
    中文：通过这次交流。
    """

    _ft_has: FtHas = {
        "ohlcv_candle_limit": 1000,
    }
