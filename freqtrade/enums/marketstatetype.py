from enum import Enum


class MarketDirection(Enum):
    """
    Enum for various market directions.
    中文：各种市场方向的枚举。
    """

    LONG = "long"
    SHORT = "short"
    EVEN = "even"
    NONE = "none"

    def __str__(self):
        # convert to string
        # 转换为字符串
        return self.value
