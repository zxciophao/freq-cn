from enum import Enum


class MarginMode(str, Enum):
    """
    Enum to distinguish between
    中文：枚举来区分
    cross margin/futures margin_mode and
    中文：全仓保证金/期货保证金模式和
    isolated margin/futures margin_mode
    中文：逐仓保证金/期货保证金模式
    """

    CROSS = "cross"
    ISOLATED = "isolated"
    NONE = ""

    def __str__(self):
        return f"{self.value.lower()}"
