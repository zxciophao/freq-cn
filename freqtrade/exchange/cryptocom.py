"""Crypto.com exchange subclass"""

import logging

from freqtrade.exchange import Exchange
from freqtrade.exchange.exchange_types import FtHas


logger = logging.getLogger(__name__)


class Cryptocom(Exchange):
    """Crypto.com exchange class.
    Contains adjustments needed for Freqtrade to work with this exchange.
    中文：包含 Freqtrade 与该交易所合作所需的调整。
    """

    _ft_has: FtHas = {
        "ohlcv_candle_limit": 300,
    }
