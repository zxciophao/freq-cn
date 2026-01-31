import logging

import numpy as np  # noqa
# 我是
import pandas as pd  # noqa
# 我是
import talib.abstract as ta
from pandas import DataFrame
from technical import qtpylib

from freqtrade.strategy import IntParameter, IStrategy, merge_informative_pair  # noqa
# 我是


logger = logging.getLogger(__name__)


class FreqaiExampleHybridStrategy(IStrategy):
    """
    Example of a hybrid FreqAI strat, designed to illustrate how a user may employ
    中文：混合 FreqAI 策略的示例，旨在说明用户如何使用
    FreqAI to bolster a typical Freqtrade strategy.
    中文：FreqAI 支持典型的 Freqtrade 策略。

    Launching this strategy would be:
    中文：启动这一战略将是：

    freqtrade trade --strategy FreqaiExampleHybridStrategy --strategy-path freqtrade/templates
    中文：freqtrade trade --strategy FreqaiExampleHybridStrategy --strategy-path freqtrade/templates
    --freqaimodel XGBoostClassifier --config config_examples/config_freqai.example.json
    中文：--freqaimodel XGBoostClassifier --config config_examples/config_freqai.example.json

    or the user simply adds this to their config:
    中文：或者用户只需将其添加到他们的配置中：

    "freqai": {
    中文：“频率”：{
        "enabled": true,
        中文：“启用”：正确，
        "purge_old_models": 2,
        中文：“purge_old_models”：2，
        "train_period_days": 15,
        中文：“train_period_days”：15，
        "identifier": "unique-id",
        中文：“标识符”：“唯一ID”，
        "feature_parameters": {
        中文：“功能参数”：{
            "include_timeframes": [
            中文：“包括_时间范围”：[
                "3m",
                中文：“3米”，
                "15m",
                中文：“15m”，
                "1h"
                中文：“1小时”
            ],
            "include_corr_pairlist": [
            中文：“include_corr_pairlist”：[
                "BTC/USDT",
                中文：“比特币/泰达币”，
                "ETH/USDT"
                中文：“以太坊/泰达币”
            ],
            "label_period_candles": 20,
            中文：“label_period_candles”：20，
            "include_shifted_candles": 2,
            中文：“include_shifted_candles”：2，
            "DI_threshold": 0.9,
            中文：“DI_阈值”：0.9，
            "weight_factor": 0.9,
            中文：“权重系数”：0.9，
            "principal_component_analysis": false,
            中文：“principal_component_analysis”：假，
            "use_SVM_to_remove_outliers": true,
            中文：“use_SVM_to_remove_outliers”：true，
            "indicator_periods_candles": [10, 20]
            中文：“indicator_periods_candles”：[10, 20]
        },
        "data_split_parameters": {
        中文：“数据分割参数”：{
            "test_size": 0,
            中文：“测试大小”：0，
            "random_state": 1
            中文：“随机状态”：1
        },
        "model_training_parameters": {
        中文：“模型训练参数”：{
            "n_estimators": 800
            中文：“n_估计器”：800
        }
    },

    Thanks to @smarmau and @johanvulgt for developing and sharing the strategy.
    中文：感谢@smarmau 和@johanvulgt 制定和分享该策略。
    """

    minimal_roi = {
        # "120": 0.0,  # exit after 120 minutes at break even
        # "120": 0.0, # 120 分钟后盈亏平衡退出
        "60": 0.01,
        "30": 0.02,
        "0": 0.04,
    }

    plot_config = {
        "main_plot": {
            "tema": {},
        },
        "subplots": {
            "MACD": {
                "macd": {"color": "blue"},
                "macdsignal": {"color": "orange"},
            },
            "RSI": {
                "rsi": {"color": "red"},
            },
            "Up_or_down": {
                "&s-up_or_down": {"color": "green"},
            },
        },
    }

    process_only_new_candles = True
    stoploss = -0.05
    use_exit_signal = True
    startup_candle_count: int = 30
    can_short = True

    # Hyperoptable parameters
    # 超适参数
    buy_rsi = IntParameter(low=1, high=50, default=30, space="buy", optimize=True, load=True)
    sell_rsi = IntParameter(low=50, high=100, default=70, space="sell", optimize=True, load=True)
    short_rsi = IntParameter(low=51, high=100, default=70, space="sell", optimize=True, load=True)
    exit_short_rsi = IntParameter(low=1, high=50, default=30, space="buy", optimize=True, load=True)

    def feature_engineering_expand_all(
        self, dataframe: DataFrame, period: int, metadata: dict, **kwargs
    ) -> DataFrame:
        """
        *Only functional with FreqAI enabled strategies*
        中文：*仅适用于启用 FreqAI 的策略*
        This function will automatically expand the defined features on the config defined
        中文：该函数会自动扩展配置上定义的功能
        `indicator_periods_candles`, `include_timeframes`, `include_shifted_candles`, and
        中文：`indicator_periods_candles`、`include_timeframes`、`include_shifted_candles` 和
        `include_corr_pairs`. In other words, a single feature defined in this function
        中文：`include_corr_pairs`。换句话说，该函数中定义的单个特征
        will automatically expand to a total of
        中文：将自动扩展到总共
        `indicator_periods_candles` * `include_timeframes` * `include_shifted_candles` *
        中文：`indicator_periods_candles` * `include_timeframes` * `include_shifted_candles` *
        `include_corr_pairs` numbers of features added to the model.
        中文：添加到模型中的“include_corr_pairs”特征数量。

        All features must be prepended with `%` to be recognized by FreqAI internals.
        中文：所有功能都必须在前面加上“%”才能被 FreqAI 内部识别。

        More details on how these config defined parameters accelerate feature engineering
        中文：有关这些配置定义的参数如何加速特征工程的更多详细信息
        in the documentation at:
        中文：在文档中：

        https://www.freqtrade.io/en/latest/freqai-parameter-table/#feature-parameters
        中文：https://www.freqtrade.io/en/latest/freqai-parameter-table/#feature-parameters

        https://www.freqtrade.io/en/latest/freqai-feature-engineering/#defining-the-features
        中文：https://www.freqtrade.io/en/latest/freqai-feature-engineering/#defining-the-features

        :param dataframe: strategy dataframe which will receive the features
        中文：dataframe：将接收特征的策略数据框
        :param period: period of the indicator - usage example:
        中文：period：指标周期 - 使用示例：
        :param metadata: metadata of current pair
        中文：metadata：当前对的元数据
        dataframe["%-ema-period"] = ta.EMA(dataframe, timeperiod=period)
        中文：dataframe["%-ema-period"] = ta.EMA(dataframe, timeperiod=period)
        """

        dataframe["%-rsi-period"] = ta.RSI(dataframe, timeperiod=period)
        dataframe["%-mfi-period"] = ta.MFI(dataframe, timeperiod=period)
        dataframe["%-adx-period"] = ta.ADX(dataframe, timeperiod=period)
        dataframe["%-sma-period"] = ta.SMA(dataframe, timeperiod=period)
        dataframe["%-ema-period"] = ta.EMA(dataframe, timeperiod=period)

        bollinger = qtpylib.bollinger_bands(
            qtpylib.typical_price(dataframe), window=period, stds=2.2
        )
        dataframe["bb_lowerband-period"] = bollinger["lower"]
        dataframe["bb_middleband-period"] = bollinger["mid"]
        dataframe["bb_upperband-period"] = bollinger["upper"]

        dataframe["%-bb_width-period"] = (
            dataframe["bb_upperband-period"] - dataframe["bb_lowerband-period"]
        ) / dataframe["bb_middleband-period"]
        dataframe["%-close-bb_lower-period"] = dataframe["close"] / dataframe["bb_lowerband-period"]

        dataframe["%-roc-period"] = ta.ROC(dataframe, timeperiod=period)

        dataframe["%-relative_volume-period"] = (
            dataframe["volume"] / dataframe["volume"].rolling(period).mean()
        )

        return dataframe

    def feature_engineering_expand_basic(
        self, dataframe: DataFrame, metadata: dict, **kwargs
    ) -> DataFrame:
        """
        *Only functional with FreqAI enabled strategies*
        中文：*仅适用于启用 FreqAI 的策略*
        This function will automatically expand the defined features on the config defined
        中文：该函数会自动扩展配置上定义的功能
        `include_timeframes`, `include_shifted_candles`, and `include_corr_pairs`.
        中文：`include_timeframes`、`include_shifted_candles` 和 `include_corr_pairs`。
        In other words, a single feature defined in this function
        中文：换句话说，该函数中定义的单个特征
        will automatically expand to a total of
        中文：将自动扩展到总共
        `include_timeframes` * `include_shifted_candles` * `include_corr_pairs`
        中文：`include_timeframes` * `include_shifted_candles` * `include_corr_pairs`
        numbers of features added to the model.
        中文：添加到模型的特征数量。

        Features defined here will *not* be automatically duplicated on user defined
        中文：此处定义的功能*不会*自​​动复制到用户定义的功能上
        `indicator_periods_candles`
        中文：`指标_周期_蜡烛`

        All features must be prepended with `%` to be recognized by FreqAI internals.
        中文：所有功能都必须在前面加上“%”才能被 FreqAI 内部识别。

        More details on how these config defined parameters accelerate feature engineering
        中文：有关这些配置定义的参数如何加速特征工程的更多详细信息
        in the documentation at:
        中文：在文档中：

        https://www.freqtrade.io/en/latest/freqai-parameter-table/#feature-parameters
        中文：https://www.freqtrade.io/en/latest/freqai-parameter-table/#feature-parameters

        https://www.freqtrade.io/en/latest/freqai-feature-engineering/#defining-the-features
        中文：https://www.freqtrade.io/en/latest/freqai-feature-engineering/#defining-the-features

        :param dataframe: strategy dataframe which will receive the features
        中文：dataframe：将接收特征的策略数据框
        :param metadata: metadata of current pair
        中文：metadata：当前对的元数据
        dataframe["%-pct-change"] = dataframe["close"].pct_change()
        中文：dataframe["%-pct-change"] = dataframe["close"].pct_change()
        dataframe["%-ema-200"] = ta.EMA(dataframe, timeperiod=200)
        中文：dataframe["%-ema-200"] = ta.EMA(dataframe, 时间段=200)
        """
        dataframe["%-pct-change"] = dataframe["close"].pct_change()
        dataframe["%-raw_volume"] = dataframe["volume"]
        dataframe["%-raw_price"] = dataframe["close"]
        return dataframe

    def feature_engineering_standard(
        self, dataframe: DataFrame, metadata: dict, **kwargs
    ) -> DataFrame:
        """
        *Only functional with FreqAI enabled strategies*
        中文：*仅适用于启用 FreqAI 的策略*
        This optional function will be called once with the dataframe of the base timeframe.
        中文：此可选函数将使用基本时间帧的数据帧调用一次。
        This is the final function to be called, which means that the dataframe entering this
        中文：这是最终要调用的函数，这意味着输入此函数的数据帧
        function will contain all the features and columns created by all other
        中文：函数将包含所有其他函数创建的所有特征和列
        freqai_feature_engineering_* functions.
        中文：freqai_feature_engineering_* 函数。

        This function is a good place to do custom exotic feature extractions (e.g. tsfresh).
        中文：此函数是进行自定义奇异特征提取（例如 tsfresh）的好地方。
        This function is a good place for any feature that should not be auto-expanded upon
        中文：此函数适合任何不应自动扩展的功能
        (e.g. day of the week).
        中文：（例如一周中的某一天）。

        All features must be prepended with `%` to be recognized by FreqAI internals.
        中文：所有功能都必须在前面加上“%”才能被 FreqAI 内部识别。

        More details about feature engineering available:
        中文：有关可用特征工程的更多详细信息：

        https://www.freqtrade.io/en/latest/freqai-feature-engineering
        中文：https://www.freqtrade.io/en/latest/freqai-feature-engineering

        :param dataframe: strategy dataframe which will receive the features
        中文：dataframe：将接收特征的策略数据框
        :param metadata: metadata of current pair
        中文：metadata：当前对的元数据
        usage example: dataframe["%-day_of_week"] = (dataframe["date"].dt.dayofweek + 1) / 7
        中文：用法示例：dataframe["%-day_of_week"] = (dataframe["date"].dt.dayofweek + 1) / 7
        """
        dataframe["%-day_of_week"] = dataframe["date"].dt.dayofweek
        dataframe["%-hour_of_day"] = dataframe["date"].dt.hour
        return dataframe

    def set_freqai_targets(self, dataframe: DataFrame, metadata: dict, **kwargs) -> DataFrame:
        """
        *Only functional with FreqAI enabled strategies*
        中文：*仅适用于启用 FreqAI 的策略*
        Required function to set the targets for the model.
        中文：设置模型目标所需的函数。
        All targets must be prepended with `&` to be recognized by the FreqAI internals.
        中文：所有目标都必须在前面加上“&”才能被 FreqAI 内部识别。

        More details about feature engineering available:
        中文：有关可用特征工程的更多详细信息：

        https://www.freqtrade.io/en/latest/freqai-feature-engineering
        中文：https://www.freqtrade.io/en/latest/freqai-feature-engineering

        :param dataframe: strategy dataframe which will receive the targets
        中文：dataframe：将接收目标的策略数据框
        :param metadata: metadata of current pair
        中文：metadata：当前对的元数据
        usage example: dataframe["&-target"] = dataframe["close"].shift(-1) / dataframe["close"]
        中文：使用示例： dataframe["&-target"] = dataframe["close"].shift(-1) / dataframe["close"]
        """
        self.freqai.class_names = ["down", "up"]
        dataframe["&s-up_or_down"] = np.where(
            dataframe["close"].shift(-50) > dataframe["close"], "up", "down"
        )

        return dataframe

    def populate_indicators(self, dataframe: DataFrame, metadata: dict) -> DataFrame:  # noqa: C901
    # 我：C901
        # User creates their own custom strat here. Present example is a supertrend
        # 用户在这里创建自己的自定义策略。当前的例子是一个超级趋势
        # based strategy.
        # 为基础的策略。

        dataframe = self.freqai.start(dataframe, metadata, self)

        # TA indicators to combine with the Freqai targets
        # 与 Freqai 目标相结合的 TA 指标
        # RSI
        # 相对强弱指数
        dataframe["rsi"] = ta.RSI(dataframe)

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

        # TEMA - Triple Exponential Moving Average
        # TEMA - 三重指数移动平均线
        dataframe["tema"] = ta.TEMA(dataframe, timeperiod=9)

        return dataframe

    def populate_entry_trend(self, df: DataFrame, metadata: dict) -> DataFrame:
        df.loc[
            (
                # Signal: RSI crosses above 30
                # 信号：RSI 突破 30
                (qtpylib.crossed_above(df["rsi"], self.buy_rsi.value))
                & (df["tema"] <= df["bb_middleband"])  # Guard: tema below BB middle
                # 后卫： BB中线以下的球队
                & (df["tema"] > df["tema"].shift(1))  # Guard: tema is raising
                # 后卫：球队正在加注
                & (df["volume"] > 0)  # Make sure Volume is not 0
                # 确保音量不为 0
                & (df["do_predict"] == 1)  # Make sure Freqai is confident in the prediction
                # 确保 Freqai 对预测充满信心
                &
                # Only enter trade if Freqai thinks the trend is in this direction
                # 仅当 Freqai 认为趋势朝这个方向时才进入交易
                (df["&s-up_or_down"] == "up")
            ),
            "enter_long",
        ] = 1

        df.loc[
            (
                # Signal: RSI crosses above 70
                # 信号：RSI 突破 70
                (qtpylib.crossed_above(df["rsi"], self.short_rsi.value))
                & (df["tema"] > df["bb_middleband"])  # Guard: tema above BB middle
                # 后卫： BB 中锋以上球队
                & (df["tema"] < df["tema"].shift(1))  # Guard: tema is falling
                # 后卫：球队正在倒下
                & (df["volume"] > 0)  # Make sure Volume is not 0
                # 确保音量不为 0
                & (df["do_predict"] == 1)  # Make sure Freqai is confident in the prediction
                # 确保 Freqai 对预测充满信心
                &
                # Only enter trade if Freqai thinks the trend is in this direction
                # 仅当 Freqai 认为趋势朝这个方向时才进入交易
                (df["&s-up_or_down"] == "down")
            ),
            "enter_short",
        ] = 1

        return df

    def populate_exit_trend(self, df: DataFrame, metadata: dict) -> DataFrame:
        df.loc[
            (
                # Signal: RSI crosses above 70
                # 信号：RSI 突破 70
                (qtpylib.crossed_above(df["rsi"], self.sell_rsi.value))
                & (df["tema"] > df["bb_middleband"])  # Guard: tema above BB middle
                # 后卫： BB 中锋以上球队
                & (df["tema"] < df["tema"].shift(1))  # Guard: tema is falling
                # 后卫：球队正在倒下
                & (df["volume"] > 0)  # Make sure Volume is not 0
                # 确保音量不为 0
            ),
            "exit_long",
        ] = 1

        df.loc[
            (
                # Signal: RSI crosses above 30
                # 信号：RSI 突破 30
                (qtpylib.crossed_above(df["rsi"], self.exit_short_rsi.value))
                &
                # Guard: tema below BB middle
                # 后卫： BB中线以下的球队
                (df["tema"] <= df["bb_middleband"])
                & (df["tema"] > df["tema"].shift(1))  # Guard: tema is raising
                # 后卫：球队正在加注
                & (df["volume"] > 0)  # Make sure Volume is not 0
                # 确保音量不为 0
            ),
            "exit_short",
        ] = 1

        return df
