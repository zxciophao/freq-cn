import logging

from freqtrade.exchange import Exchange
from freqtrade.exchange.exchange_types import FtHas


logger = logging.getLogger(__name__)


class Luno(Exchange):
    """
    Luno exchange class. Contains adjustments needed for Freqtrade to work
    中文：卢诺交流班。包含 Freqtrade 工作所需的调整
    with this exchange.
    中文：通过这次交流。

    Please note that this exchange is not included in the list of exchanges
    中文：请注意，该交易所不包含在交易所列表中
    officially supported by the Freqtrade development team. So some features
    中文：由 Freqtrade 开发团队官方支持。那么一些功能
    may still not work as expected.
    中文：可能仍然无法按预期工作。
    """

    _ft_has: FtHas = {
        "ohlcv_has_history": False,  # Only provides the last 1000 candles
        # 只提供最后1000支蜡烛
        "always_require_api_keys": True,  # Requires API keys to fetch candles
        # 需要 API 密钥才能获取蜡烛
        "trades_has_history": False,  # Only the last 24h are available
        # 仅最后 24 小时可用
    }
