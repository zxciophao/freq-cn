from enum import Enum


class BacktestState(Enum):
    """
    Bot application states
    中文：机器人应用程序状态
    """

    STARTUP = 1
    DATALOAD = 2
    ANALYZE = 3
    CONVERT = 4
    BACKTEST = 5

    def __str__(self):
        return f"{self.name.lower()}"
