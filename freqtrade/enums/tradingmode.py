from enum import Enum


class TradingMode(str, Enum):
    """
    Enum to distinguish between
    中文：枚举来区分
    spot, margin, futures or any other trading method
    中文：现货、保证金、期货或任何其他交易方式
    """

    SPOT = "spot"
    MARGIN = "margin"
    FUTURES = "futures"

    def __str__(self):
        return f"{self.name.lower()}"
