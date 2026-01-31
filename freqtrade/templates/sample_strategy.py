# pragma pylint: disable=missing-docstring, invalid-name, pointless-string-statement
# pragma pylint：disable=missing-docstring、无效名称、无意义的字符串语句
# flake8: noqa: F401
# flake8：忽略 F401
# isort: skip_file
# isort：跳过该文件
# --- Do not remove these imports ---
# --- 不要删除这些导入 ---
import numpy as np
import pandas as pd
from datetime import datetime, timedelta, timezone
from pandas import DataFrame
from typing import Optional, Union

from freqtrade.strategy import (
    IStrategy,
    Trade,
    Order,
    PairLocks,
    informative,  # @informative decorator
    # @信息装饰器
    # Hyperopt Parameters
    # 超优化参数
    BooleanParameter,
    CategoricalParameter,
    DecimalParameter,
    IntParameter,
    RealParameter,
    # timeframe helpers
    # 时间框架助手
    timeframe_to_minutes,
    timeframe_to_next_date,
    timeframe_to_prev_date,
    # Strategy helper functions
    # 策略辅助函数
    merge_informative_pair,
    stoploss_from_absolute,
    stoploss_from_open,
)

# --------------------------------
# Add your lib to import here
# 添加要在此处导入的库
import talib.abstract as ta
from technical import qtpylib


# This class is a sample. Feel free to customize it.
# 该类是一个示例。请随意定制它。
class SampleStrategy(IStrategy):
    """
    This is a sample strategy to inspire you.
    中文：这是一个可以激励您的示例策略。
    More information in https://www.freqtrade.io/en/latest/strategy-customization/
    中文：更多信息请参见 https://www.freqtrade.io/en/latest/strategy-customization/

    You can:
    中文：你可以：
        :return: a Dataframe with all mandatory indicators for the strategies
        中文：返回：包含策略所有强制性指标的数据框
    - Rename the class name (Do not forget to update class_name)
    中文：- 重命名类名（不要忘记更新class_name）
    - Add any methods you want to build your strategy
    中文：- 添加您想要构建策略的任何方法
    - Add any lib you need to build your strategy
    中文：- 添加构建策略所需的任何库

    You must keep:
    中文：您必须保留：
    - the lib in the section "Do not remove these libs"
    中文：-“不要删除这些库”部分中的库
    - the methods: populate_indicators, populate_entry_trend, populate_exit_trend
    中文：- 方法：populate_indicators、populate_entry_trend、populate_exit_trend
    You should keep:
    中文：你应该保留：
    - timeframe, minimal_roi, stoploss, trailing_*
    中文：- 时间范围、minimum_roi、止损、trailing_*
    """

    # Strategy interface version - allow new iterations of the strategy interface.
    # 策略界面版本 - 允许策略界面的新迭代。
    # Check the documentation or the Sample strategy to get the latest version.
    # 检查文档或示例策略以获取最新版本。
    INTERFACE_VERSION = 3   # 配置版本

    # Can this strategy go short?
    # 这个策略可以做空吗？
    can_short: bool = False

    # Minimal ROI designed for the strategy.
    # 为该策略设计的最小投资回报率。
    # This attribute will be overridden if the config file contains "minimal_roi".
    # 如果配置文件包含“minimal_roi”，则该属性将被覆盖。
    minimal_roi = {
        # "120": 0.0,  # exit after 120 minutes at break even
        # "120": 0.0, # 120 分钟后盈亏平衡退出
        "60": 0.01,
        "30": 0.02,
        "0": 0.04,
    }

    # Optimal stoploss designed for the strategy.
    # 为策略设计的最佳止损。
    # This attribute will be overridden if the config file contains "stoploss".
    # 如果配置文件包含“stoploss”，则该属性将被覆盖。
    stoploss = -0.10

    # Trailing stoploss
    # 追踪止损
    trailing_stop = False
    # trailing_only_offset_is_reached = False
    # Trailing_only_offset_is_reached = False
    # trailing_stop_positive = 0.01
    # 尾随停止正值 = 0.01
    # trailing_stop_positive_offset = 0.0  # Disabled / not configured
    # Trailing_stop_positive_offset = 0.0 # 禁用/未配置

    # Optimal timeframe for the strategy.
    # 该策略的最佳时间范围。
    timeframe = "5m"

    # Run "populate_indicators()" only for new candle.
    # 仅针对新蜡烛运行“populate_indicators()”。
    process_only_new_candles = True

    # These values can be overridden in the config.
    # 这些值可以在配置中被覆盖。
    use_exit_signal = True
    exit_profit_only = False
    ignore_roi_if_entry_signal = False

    # Hyperoptable parameters
    # 超适参数
    buy_rsi = IntParameter(low=1, high=50, default=30, space="buy", optimize=True, load=True)
    sell_rsi = IntParameter(low=50, high=100, default=70, space="sell", optimize=True, load=True)
    short_rsi = IntParameter(low=51, high=100, default=70, space="sell", optimize=True, load=True)
    exit_short_rsi = IntParameter(
        low=1, high=50, default=30, space="exit", optimize=True, load=True
    )

    # Number of candles the strategy requires before producing valid signals
    # 策略在产生有效信号之前所需的蜡烛数量
    startup_candle_count: int = 200

    # Optional order type mapping.
    # 可选订单类型映射。
    order_types = {
        "entry": "limit",
        "exit": "limit",
        "stoploss": "market",
        "stoploss_on_exchange": False,
    }

    # Optional order time in force.
    # 可选订购时间有效。
    order_time_in_force = {"entry": "GTC", "exit": "GTC"}

    plot_config = {
        "main_plot": {
            "tema": {},
            "sar": {"color": "white"},
        },
        "subplots": {
            "MACD": {
                "macd": {"color": "blue"},
                "macdsignal": {"color": "orange"},
            },
            "RSI": {
                "rsi": {"color": "red"},
            },
        },
    }

    def informative_pairs(self):
        """
        Define additional, informative pair/interval combinations to be cached from the exchange.
        中文：定义要从交换缓存的附加信息对/间隔组合。
        These pair/interval combinations are non-tradeable, unless they are part
        中文：这些货币对/区间组合是不可交易的，除非它们是
        of the whitelist as well.
        中文：也列入白名单。
        For more information, please consult the documentation
        中文：如需了解更多信息，请查阅文档
        :return: List of tuples in the format (pair, interval)
        中文：返回：格式为（对，间隔）的元组列表
            Sample: return [("ETH/USDT", "5m"),
            中文：示例：返回[("ETH/USDT", "5m"),
                            ("BTC/USDT", "15m"),
                            中文：（“BTC/USDT”，“15m”），
                            ]
        """
        return []

    def populate_indicators(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        """
        Adds several different TA indicators to the given DataFrame
        中文：向给定的 DataFrame 添加几个不同的 TA 指标

        Performance Note: For the best performance be frugal on the number of indicators
        中文：性能说明：为了获得最佳性能，请节俭指标的数量
        you are using. Let uncomment only the indicator you are using in your strategies
        中文：你正在使用。仅取消注释您在策略中使用的指标
        or your hyperopt configuration, otherwise you will waste your memory and CPU usage.
        中文：或者你的 hyperopt 配置，否则你会浪费你的内存和 CPU 使用率。
        :param dataframe: Dataframe with data from the exchange
        中文：dataframe：包含来自交易所的数据的数据框
        :param metadata: Additional information, like the currently traded pair
        中文：metadata：其他信息，例如当前交易的货币对
        :return: a Dataframe with all mandatory indicators for the strategies
        中文：返回：包含策略所有强制性指标的数据框
        """

        # Momentum Indicators
        # 动量指标
        # ------------------------------------

        # ADX
        # 平均ADX
        dataframe["adx"] = ta.ADX(dataframe)

        # # Plus Directional Indicator / Movement
        # # 加上方向指示器/运动
        # dataframe['plus_dm'] = ta.PLUS_DM(dataframe)
        # dataframe['plus_dm'] = ta.PLUS_DM(dataframe)
        # dataframe['plus_di'] = ta.PLUS_DI(dataframe)
        # dictrama [plus_s’] = in.LOLUS_DI(dataphrama)

        # # Minus Directional Indicator / Movement
        # # 负方向指示器/运动
        # dataframe['minus_dm'] = ta.MINUS_DM(dataframe)
        # dataframe['minus_dm'] = ta.MINUS_DM(dataframe)
        # dataframe['minus_di'] = ta.MINUS_DI(dataframe)
        # dataframe['minus_di'] = ta.MINUS_DI(dataframe)

        # # Aroon, Aroon Oscillator
        # # 阿隆，阿隆振荡器
        # aroon = ta.AROON(dataframe)
        # 阿隆 = ta.AROON(数据帧)
        # dataframe['aroonup'] = aroon['aroonup']
        # 数据框['aroonup'] = aron['aroonup']
        # dataframe['aroondown'] = aroon['aroondown']
        # 数据框['aroondown'] = aron['aroondown']
        # dataframe['aroonosc'] = ta.AROONOSC(dataframe)
        # dataframe['aroonosc'] = ta.AROONOSC(dataframe)

        # # Awesome Oscillator
        # # 很棒的振荡器
        # dataframe['ao'] = qtpylib.awesome_oscillator(dataframe)
        # dataframe['ao'] = qtpylib.awesome_oscillator(dataframe)

        # # Keltner Channel
        # # 肯特纳频道
        # keltner = qtpylib.keltner_channel(dataframe)
        # keltner = qtpylib.keltner_channel(数据帧)
        # dataframe["kc_upperband"] = keltner["upper"]
        # dataframe["kc_upperband"] = keltner["upper"]
        # dataframe["kc_lowerband"] = keltner["lower"]
        # dataframe["kc_lowerband"] = keltner["lower"]
        # dataframe["kc_middleband"] = keltner["mid"]
        # 数据帧["kc_middleband"] = keltner["mid"]
        # dataframe["kc_percent"] = (
        # 数据框[“kc_percent”] = (
        #     (dataframe["close"] - dataframe["kc_lowerband"]) /
        # （数据帧[“关闭”] - 数据帧[“kc_lowerband”]）/
        #     (dataframe["kc_upperband"] - dataframe["kc_lowerband"])
        # （数据帧[“kc_upperband”] - 数据帧[“kc_lowerband”]）
        # )
        # dataframe["kc_width"] = (
        # 数据框[“kc_width”] = (
        #     (dataframe["kc_upperband"] - dataframe["kc_lowerband"]) / dataframe["kc_middleband"]
        # （数据帧[“kc_upperband”] - 数据帧[“kc_lowerband”]）/数据帧[“kc_middleband”]
        # )

        # # Ultimate Oscillator
        # # 终极振荡器
        # dataframe['uo'] = ta.ULTOSC(dataframe)
        # dataframe['uo'] = ta.ULTOSC(dataframe)

        # # Commodity Channel Index: values [Oversold:-100, Overbought:100]
        # # 商品通道指数：值[超卖：-100，超买：100]
        # dataframe['cci'] = ta.CCI(dataframe)
        # Dataframe['CCCI'] = Ta.ci(Dataframe)

        # RSI
        # 相对强弱指数
        dataframe["rsi"] = ta.RSI(dataframe)

        # # Inverse Fisher transform on RSI: values [-1.0, 1.0] (https://goo.gl/2JGGoy)
        # # RSI 上的逆 Fisher 变换：值 [-1.0, 1.0] (https://goo.gl/2JGGoy)
        # rsi = 0.1 * (dataframe['rsi'] - 50)
        # rsi = 0.1 * (数据帧['rsi'] - 50)
        # dataframe['fisher_rsi'] = (np.exp(2 * rsi) - 1) / (np.exp(2 * rsi) + 1)
        # dataframe['fisher_rsi'] = (np.exp(2 * rsi) - 1) / (np.exp(2 * rsi) + 1)

        # # Inverse Fisher transform on RSI normalized: values [0.0, 100.0] (https://goo.gl/2JGGoy)
        # # RSI 标准化的逆 Fisher 变换：值 [0.0, 100.0] (https://goo.gl/2JGGoy)
        # dataframe['fisher_rsi_norma'] = 50 * (dataframe['fisher_rsi'] + 1)
        # 数据框['fisher_rsi_norma'] = 50 * (数据框['fisher_rsi'] + 1)

        # # Stochastic Slow
        # # 随机慢速
        # stoch = ta.STOCH(dataframe)
        # stoch = ta.STOCH(数据帧)
        # dataframe['slowd'] = stoch['slowd']
        # dataframe['慢速'] = stoch['慢速']
        # dataframe['slowk'] = stoch['slowk']
        # dataframe['slowk'] = stoch['slowk']

        # Stochastic Fast
        # 随机快速
        stoch_fast = ta.STOCHF(dataframe)
        dataframe["fastd"] = stoch_fast["fastd"]
        dataframe["fastk"] = stoch_fast["fastk"]

        # # Stochastic RSI
        # # 随机 RSI
        # Please read https://github.com/freqtrade/freqtrade/issues/2961 before using this.
        # 使用此之前请阅读 https://github.com/freqtrade/freqtrade/issues/2961。
        # STOCHRSI is NOT aligned with tradingview, which may result in non-expected results.
        # STOCHRSI 与交易视图不一致，这可能会导致非预期结果。
        # stoch_rsi = ta.STOCHRSI(dataframe)
        # stoch_rsi = ta.STOCHRSI(数据帧)
        # dataframe['fastd_rsi'] = stoch_rsi['fastd']
        # dataframe['fastd_rsi'] = stoch_rsi['fastd']
        # dataframe['fastk_rsi'] = stoch_rsi['fastk']
        # dataframe['fastk_rsi'] = stoch_rsi['fastk']

        # MACD
        # 平滑异同移动平均线
        macd = ta.MACD(dataframe)
        dataframe["macd"] = macd["macd"]
        dataframe["macdsignal"] = macd["macdsignal"]
        dataframe["macdhist"] = macd["macdhist"]

        # MFI
        # 微型金融机构
        dataframe["mfi"] = ta.MFI(dataframe)

        # # ROC
        # #中华民国
        # dataframe['roc'] = ta.ROC(dataframe)
        # dataframe['roc'] = ta.ROC(dataframe)

        # Overlap Studies
        # 重叠研究
        # ------------------------------------

        # Bollinger Bands
        # 布林线
        bollinger = qtpylib.bollinger_bands(qtpylib.typical_price(dataframe), window=20, stds=2)
        dataframe["bb_lowerband"] = bollinger["lower"]
        dataframe["bb_middleband"] = bollinger["mid"]
        dataframe["bb_upperband"] = bollinger["upper"]
        dataframe["bb_percent"] = (dataframe["close"] - dataframe["bb_lowerband"]) / (
            dataframe["bb_upperband"] - dataframe["bb_lowerband"]
        )
        dataframe["bb_width"] = (dataframe["bb_upperband"] - dataframe["bb_lowerband"]) / dataframe[
            "bb_middleband"
        ]

        # Bollinger Bands - Weighted (EMA based instead of SMA)
        # 布林线 - 加权（基于 EMA，而不是 SMA）
        # weighted_bollinger = qtpylib.weighted_bollinger_bands(
        # Weighted_bollinger = qtpylib.weighted_bollinger_bands(
        #     qtpylib.typical_price(dataframe), window=20, stds=2
        # qtpylib.典型_价格（数据框），窗口= 20，stds = 2
        # )
        # dataframe["wbb_upperband"] = weighted_bollinger["upper"]
        # dataframe["wbb_upperband"] = Weighted_bollinger["upper"]
        # dataframe["wbb_lowerband"] = weighted_bollinger["lower"]
        # dataframe["wbb_lowerband"] = Weighted_bollinger["lower"]
        # dataframe["wbb_middleband"] = weighted_bollinger["mid"]
        # dataframe["wbb_middleband"] = Weighted_bollinger["mid"]
        # dataframe["wbb_percent"] = (
        # 数据框[“wbb_percent”] = (
        #     (dataframe["close"] - dataframe["wbb_lowerband"]) /
        # （数据帧[“关闭”] - 数据帧[“wbb_lowerband”]）/
        #     (dataframe["wbb_upperband"] - dataframe["wbb_lowerband"])
        # （数据帧[“wbb_upperband”] - 数据帧[“wbb_lowerband”]）
        # )
        # dataframe["wbb_width"] = (
        # 数据框[“wbb_宽度”] = (
        #     (dataframe["wbb_upperband"] - dataframe["wbb_lowerband"]) /
        # （数据帧[“wbb_upperband”] - 数据帧[“wbb_lowerband”]）/
        #     dataframe["wbb_middleband"]
        # 数据帧[“wbb_middleband”]
        # )

        # # EMA - Exponential Moving Average
        # # EMA - 指数移动平均线
        # dataframe['ema3'] = ta.EMA(dataframe, timeperiod=3)
        # Dataframe['Ema3'] = Ta.ema(Dataframe, 时间段=3)
        # dataframe['ema5'] = ta.EMA(dataframe, timeperiod=5)
        # dataframe['ema5'] = ta.EMA(dataframe, 时间段=5)
        # dataframe['ema10'] = ta.EMA(dataframe, timeperiod=10)
        # dataframe['ema10'] = ta.EMA(dataframe, 时间段=10)
        # dataframe['ema21'] = ta.EMA(dataframe, timeperiod=21)
        # dataframe['ema21'] = ta.EMA(dataframe, 时间段=21)
        # dataframe['ema50'] = ta.EMA(dataframe, timeperiod=50)
        # dataframe['ema50'] = ta.EMA(dataframe, 时间段=50)
        # dataframe['ema100'] = ta.EMA(dataframe, timeperiod=100)
        # dataframe['ema100'] = ta.EMA(dataframe, 时间段=100)

        # # SMA - Simple Moving Average
        # # SMA - 简单移动平均线
        # dataframe['sma3'] = ta.SMA(dataframe, timeperiod=3)
        # 数据帧['sma3'] = ta.SMA(数据帧，时间段=3)
        # dataframe['sma5'] = ta.SMA(dataframe, timeperiod=5)
        # 数据帧['sma5'] = ta.SMA(数据帧，时间段=5)
        # dataframe['sma10'] = ta.SMA(dataframe, timeperiod=10)
        # 数据帧['sma10'] = ta.SMA(数据帧，时间段=10)
        # dataframe['sma21'] = ta.SMA(dataframe, timeperiod=21)
        # 数据帧['sma21'] = ta.SMA(数据帧，时间段=21)
        # dataframe['sma50'] = ta.SMA(dataframe, timeperiod=50)
        # 数据帧['sma50'] = ta.SMA(数据帧，时间段=50)
        # dataframe['sma100'] = ta.SMA(dataframe, timeperiod=100)
        # 数据帧['sma100'] = ta.SMA(数据帧，时间段=100)

        # Parabolic SAR
        # 抛物线转向指标
        dataframe["sar"] = ta.SAR(dataframe)

        # TEMA - Triple Exponential Moving Average
        # TEMA - 三重指数移动平均线
        dataframe["tema"] = ta.TEMA(dataframe, timeperiod=9)

        # Cycle Indicator
        # 周期指示器
        # ------------------------------------
        # Hilbert Transform Indicator - SineWave
        # 希尔伯特变换指标 - SineWave
        hilbert = ta.HT_SINE(dataframe)
        dataframe["htsine"] = hilbert["sine"]
        dataframe["htleadsine"] = hilbert["leadsine"]

        # Pattern Recognition - Bullish candlestick patterns
        # 模式识别 - 看涨烛台模式
        # ------------------------------------
        # # Hammer: values [0, 100]
        # # 锤子: 值 [0, 100]
        # dataframe['CDLHAMMER'] = ta.CDLHAMMER(dataframe)
        # 数据帧['CDLHAMMER'] = ta.CDLHAMMER(数据帧)
        # # Inverted Hammer: values [0, 100]
        # # 倒锤子：值 [0, 100]
        # dataframe['CDLINVERTEDHAMMER'] = ta.CDLINVERTEDHAMMER(dataframe)
        # 数据帧['CDLINVERTEDHAMMER'] = ta.CDLINVERTEDHAMMER(数据帧)
        # # Dragonfly Doji: values [0, 100]
        # # 蜻蜓十字星：值 [0, 100]
        # dataframe['CDLDRAGONFLYDOJI'] = ta.CDLDRAGONFLYDOJI(dataframe)
        # dataframe['CDLDRAGONFLYDOJI'] = ta.CDLDRAGONFLYDOJI(dataframe)
        # # Piercing Line: values [0, 100]
        # # 穿孔线：值 [0, 100]
        # dataframe['CDLPIERCING'] = ta.CDLPIERCING(dataframe) # values [0, 100]
        # dataframe['CDLPIERCING'] = ta.CDLPIERCING(dataframe) # 值 [0, 100]
        # # Morningstar: values [0, 100]
        # # 晨星：值 [0, 100]
        # dataframe['CDLMORNINGSTAR'] = ta.CDLMORNINGSTAR(dataframe) # values [0, 100]
        # dataframe['CDLMORNINGSTAR'] = ta.CDLMORNINGSTAR(dataframe) # 值 [0, 100]
        # # Three White Soldiers: values [0, 100]
        # # 三个白人士兵：值 [0, 100]
        # dataframe['CDL3WHITESOLDIERS'] = ta.CDL3WHITESOLDIERS(dataframe) # values [0, 100]
        # dataframe['CDL3WHITESOLDIERS'] = ta.CDL3WHITESOLDIERS(dataframe) # 值 [0, 100]

        # Pattern Recognition - Bearish candlestick patterns
        # 模式识别 - 看跌烛台模式
        # ------------------------------------
        # # Hanging Man: values [0, 100]
        # # 吊人：值 [0, 100]
        # dataframe['CDLHANGINGMAN'] = ta.CDLHANGINGMAN(dataframe)
        # dataframe['CDLHANGINGMAN'] = ta.CDLHANGINGMAN(dataframe)
        # # Shooting Star: values [0, 100]
        # # 流星：值 [0, 100]
        # dataframe['CDLSHOOTINGSTAR'] = ta.CDLSHOOTINGSTAR(dataframe)
        # 数据帧['CDLSHOOTINGSTAR'] = ta.CDLSHOOTINGSTAR(数据帧)
        # # Gravestone Doji: values [0, 100]
        # # 墓碑十字线：值 [0, 100]
        # dataframe['CDLGRAVESTONEDOJI'] = ta.CDLGRAVESTONEDOJI(dataframe)
        # 数据帧['CDLGRAVESTONEDOJI'] = ta.CDLGRAVESTONEDOJI(数据帧)
        # # Dark Cloud Cover: values [0, 100]
        # # 乌云盖顶：值 [0, 100]
        # dataframe['CDLDARKCLOUDCOVER'] = ta.CDLDARKCLOUDCOVER(dataframe)
        # 数据帧['CDLDARKCLOUDCOVER'] = ta.CDLDARKCLOUDCOVER(数据帧)
        # # Evening Doji Star: values [0, 100]
        # # 黄昏十字星: 值 [0, 100]
        # dataframe['CDLEVENINGDOJISTAR'] = ta.CDLEVENINGDOJISTAR(dataframe)
        # dataframe['CDLEVENINGDOJISTAR'] = ta.CDLEVENINGDOJISTAR(dataframe)
        # # Evening Star: values [0, 100]
        # # 晚星: 值 [0, 100]
        # dataframe['CDLEVENINGSTAR'] = ta.CDLEVENINGSTAR(dataframe)
        # 数据帧['CDLEVENINGSTAR'] = ta.CDLEVENINGSTAR(数据帧)

        # Pattern Recognition - Bullish/Bearish candlestick patterns
        # 模式识别 - 看涨/看跌烛台模式
        # ------------------------------------
        # # Three Line Strike: values [0, -100, 100]
        # # 三线打击：值 [0, -100, 100]
        # dataframe['CDL3LINESTRIKE'] = ta.CDL3LINESTRIKE(dataframe)
        # dataframe['CDL3LINESTRIKE'] = ta.CDL3LINESTRIKE(dataframe)
        # # Spinning Top: values [0, -100, 100]
        # # 陀螺：值 [0, -100, 100]
        # dataframe['CDLSPINNINGTOP'] = ta.CDLSPINNINGTOP(dataframe) # values [0, -100, 100]
        # dataframe['CDLSPINNINGTOP'] = ta.CDLSPINNINGTOP(dataframe) # 值 [0, -100, 100]
        # # Engulfing: values [0, -100, 100]
        # # 吞噬：值 [0, -100, 100]
        # dataframe['CDLENGULFING'] = ta.CDLENGULFING(dataframe) # values [0, -100, 100]
        # dataframe['CDLENGULFING'] = ta.CDLENGULFING(dataframe) # 值 [0, -100, 100]
        # # Harami: values [0, -100, 100]
        # # Harami: 值 [0, -100, 100]
        # dataframe['CDLHARAMI'] = ta.CDLHARAMI(dataframe) # values [0, -100, 100]
        # dataframe['CDLHRAMI'] = ta.CDLHRAMI(dataframe) # 值 [0, -100, 100]
        # # Three Outside Up/Down: values [0, -100, 100]
        # # 三个外向上/向下：值 [0, -100, 100]
        # dataframe['CDL3OUTSIDE'] = ta.CDL3OUTSIDE(dataframe) # values [0, -100, 100]
        # dataframe['CDL3OUTSIDE'] = ta.CDL3OUTSIDE(dataframe) # 值 [0, -100, 100]
        # # Three Inside Up/Down: values [0, -100, 100]
        # # 三内向上/向下：值 [0, -100, 100]
        # dataframe['CDL3INSIDE'] = ta.CDL3INSIDE(dataframe) # values [0, -100, 100]
        # dataframe['CDL3INSIDE'] = ta.CDL3INSIDE(dataframe) # 值 [0, -100, 100]

        # # Chart type
        # # 图表类型
        # # ------------------------------------
        # # Heikin Ashi Strategy
        # #平均足策略
        # heikinashi = qtpylib.heikinashi(dataframe)
        # heikinashi = qtpylib.heikinashi(数据帧)
        # dataframe['ha_open'] = heikinashi['open']
        # dataframe['ha_open'] = heikinashi['open']
        # dataframe['ha_close'] = heikinashi['close']
        # dataframe['ha_close'] = heikinashi['close']
        # dataframe['ha_high'] = heikinashi['high']
        # dataframe['ha_high'] = heikinashi['high']
        # dataframe['ha_low'] = heikinashi['low']
        # dataframe['ha_low'] = heikinashi['low']

        # Retrieve best bid and best ask from the orderbook
        # 从订单簿中检索最佳出价和最佳要价
        # ------------------------------------
        """
        # first check if dataprovider is available
        中文：# 首先检查dataprovider是否可用
        if self.dp:
        中文：如果 self.dp:
            if self.dp.runmode.value in ('live', 'dry_run'):
            中文：if self.dp.runmode.value in ('live', 'dry_run'):
                ob = self.dp.orderbook(metadata['pair'], 1)
                中文：ob = self.dp.orderbook(metadata['pair'], 1)
                dataframe['best_bid'] = ob['bids'][0][0]
                中文：dataframe['best_bid'] = ob['bids'][0][0]
                dataframe['best_ask'] = ob['asks'][0][0]
                中文：dataframe['best_ask'] = ob['asks'][0][0]
        """

        return dataframe

    def populate_entry_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        """
        Based on TA indicators, populates the entry signal for the given dataframe
        中文：基于 TA 指标，填充给定数据帧的入口信号
        :param dataframe: DataFrame
        中文：dataframe：数据框
        :param metadata: Additional information, like the currently traded pair
        中文：metadata：其他信息，例如当前交易的货币对
        :return: DataFrame with entry columns populated
        中文：返回：填充了条目列的 DataFrame
        """
        dataframe.loc[
            (
                # Signal: RSI crosses above 30
                # 信号：RSI 突破 30
                (qtpylib.crossed_above(dataframe["rsi"], self.buy_rsi.value))
                & (dataframe["tema"] <= dataframe["bb_middleband"])  # Guard: tema below BB middle
                # 后卫： BB中线以下的球队
                & (dataframe["tema"] > dataframe["tema"].shift(1))  # Guard: tema is raising
                # 后卫：球队正在加注
                & (dataframe["volume"] > 0)  # Make sure Volume is not 0
                # 确保音量不为 0
            ),
            "enter_long",
        ] = 1

        dataframe.loc[
            (
                # Signal: RSI crosses above 70
                # 信号：RSI 突破 70
                (qtpylib.crossed_above(dataframe["rsi"], self.short_rsi.value))
                & (dataframe["tema"] > dataframe["bb_middleband"])  # Guard: tema above BB middle
                # 后卫： BB 中锋以上球队
                & (dataframe["tema"] < dataframe["tema"].shift(1))  # Guard: tema is falling
                # 后卫：球队正在倒下
                & (dataframe["volume"] > 0)  # Make sure Volume is not 0
                # 确保音量不为 0
            ),
            "enter_short",
        ] = 1

        return dataframe

    def populate_exit_trend(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        """
        Based on TA indicators, populates the exit signal for the given dataframe
        中文：基于 TA 指标，填充给定数据帧的退出信号
        :param dataframe: DataFrame
        中文：dataframe：数据框
        :param metadata: Additional information, like the currently traded pair
        中文：metadata：其他信息，例如当前交易的货币对
        :return: DataFrame with exit columns populated
        中文：返回：填充了退出列的 DataFrame
        """
        dataframe.loc[
            (
                # Signal: RSI crosses above 70
                # 信号：RSI 突破 70
                (qtpylib.crossed_above(dataframe["rsi"], self.sell_rsi.value))
                & (dataframe["tema"] > dataframe["bb_middleband"])  # Guard: tema above BB middle
                # 后卫： BB 中锋以上球队
                & (dataframe["tema"] < dataframe["tema"].shift(1))  # Guard: tema is falling
                # 后卫：球队正在倒下
                & (dataframe["volume"] > 0)  # Make sure Volume is not 0
                # 确保音量不为 0
            ),
            "exit_long",
        ] = 1

        dataframe.loc[
            (
                # Signal: RSI crosses above 30
                # 信号：RSI 突破 30
                (qtpylib.crossed_above(dataframe["rsi"], self.exit_short_rsi.value))
                &
                # Guard: tema below BB middle
                # 后卫： BB中线以下的球队
                (dataframe["tema"] <= dataframe["bb_middleband"])
                & (dataframe["tema"] > dataframe["tema"].shift(1))  # Guard: tema is raising
                # 后卫：球队正在加注
                & (dataframe["volume"] > 0)  # Make sure Volume is not 0
                # 确保音量不为 0
            ),
            "exit_short",
        ] = 1

        return dataframe
