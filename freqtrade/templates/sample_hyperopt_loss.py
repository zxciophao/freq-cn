from datetime import datetime
from math import exp

from pandas import DataFrame

from freqtrade.constants import Config
from freqtrade.optimize.hyperopt import IHyperOptLoss


# Define some constants:
# 定义一些常量：

# set TARGET_TRADES to suit your number concurrent trades so its realistic
# 设置 TARGET_TRADES 以适合您的并发交易数量，使其切合实际
# to the number of days
# 到天数
TARGET_TRADES = 600
# This is assumed to be expected avg profit * expected trade count.
# 假设这是预期平均利润 * 预期交易数量。
# For example, for 0.35% avg per trade (or 0.0035 as ratio) and 1100 trades,
# 例如，对于每笔交易的平均 0.35%（或比率为 0.0035）和 1100 笔交易，
# self.expected_max_profit = 3.85
# 自我预期最大利润 = 3.85
# Check that the reported Σ% values do not exceed this!
# 检查报告的 Σ% 值是否超过此值！
# Note, this is ratio. 3.85 stated above means 385Σ%.
# 注意，这是比率。上述3.85表示385Σ%。
EXPECTED_MAX_PROFIT = 3.0

# max average trade duration in minutes
# 最大平均交易持续时间（分钟）
# if eval ends with higher value, we consider it a failed eval
# 如果 eval 以更高的值结束，我们认为它是失败的 eval
MAX_ACCEPTED_TRADE_DURATION = 300


class SampleHyperOptLoss(IHyperOptLoss):
    """
    Defines the default loss function for hyperopt
    中文：定义 hyperopt 的默认损失函数
    This is intended to give you some inspiration for your own loss function.
    中文：这是为了给你自己的损失函数一些启发。

    The Function needs to return a number (float) - which becomes smaller for better backtest
    中文：该函数需要返回一个数字（浮点数） - 为了更好的回测，该数字会变小
    results.
    中文：结果。
    """

    @staticmethod
    def hyperopt_loss_function(
        results: DataFrame,
        trade_count: int,
        min_date: datetime,
        max_date: datetime,
        config: Config,
        processed: dict[str, DataFrame],
        *args,
        **kwargs,
    ) -> float:
        """
        Objective function, returns smaller number for better results
        中文：目标函数，返回较小的数字以获得更好的结果
        """
        total_profit = results["profit_ratio"].sum()
        trade_duration = results["trade_duration"].mean()

        trade_loss = 1 - 0.25 * exp(-((trade_count - TARGET_TRADES) ** 2) / 10**5.8)
        profit_loss = max(0, 1 - total_profit / EXPECTED_MAX_PROFIT)
        duration_loss = 0.4 * min(trade_duration / MAX_ACCEPTED_TRADE_DURATION, 1)
        result = trade_loss + profit_loss + duration_loss
        return result
