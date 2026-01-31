import logging
from functools import reduce

import talib.abstract as ta
from pandas import DataFrame
from technical import qtpylib

from freqtrade.strategy import IStrategy


logger = logging.getLogger(__name__)


class FreqaiExampleStrategy(IStrategy):
    """
    Example strategy showing how the user connects their own
    中文：显示用户如何连接自己的策略示例
    IFreqaiModel to the strategy.
    中文：IFreqaiModel 到策略。

    Warning! This is a showcase of functionality,
    中文：警告！这是功能的展示，
    which means that it is designed to show various functions of FreqAI
    中文：这意味着它是为了展示FreqAI的各种功能而设计的
    and it runs on all computers. We use this showcase to help users
    中文：它可以在所有计算机上运行。我们使用这个展示来帮助用户
    understand how to build a strategy, and we use it as a benchmark
    中文：了解如何制定策略，我们将其作为基准
    to help debug possible problems.
    中文：帮助调试可能出现的问题。

    This means this is *not* meant to be run live in production.
    中文：这意味着这“不”意味着在生产中实时运行。
    """

    minimal_roi = {"0": 0.1, "240": -1}

    plot_config = {
        "main_plot": {},
        "subplots": {
            "&-s_close": {"&-s_close": {"color": "blue"}},
            "do_predict": {
                "do_predict": {"color": "brown"},
            },
        },
    }

    process_only_new_candles = True
    stoploss = -0.05
    use_exit_signal = True
    # this is the maximum period fed to talib (timeframe independent)
    # 这是向 talib 提供的最长周期（与时间范围无关）
    startup_candle_count: int = 40
    can_short = True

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

        Access metadata such as the current pair/timeframe with:
        中文：通过以下方式访问元数据，例如当前货币对/时间范围：

        `metadata["pair"]` `metadata["tf"]`
        中文：`元数据["pair"]` `元数据["tf"]`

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

        Access metadata such as the current pair/timeframe with:
        中文：通过以下方式访问元数据，例如当前货币对/时间范围：

        `metadata["pair"]` `metadata["tf"]`
        中文：`元数据["pair"]` `元数据["tf"]`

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

        Access metadata such as the current pair with:
        中文：访问元数据，例如当前对：

        `metadata["pair"]`
        中文：`元数据[“对”]`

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

        Access metadata such as the current pair with:
        中文：访问元数据，例如当前对：

        `metadata["pair"]`
        中文：`元数据[“对”]`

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
        dataframe["&-s_close"] = (
            dataframe["close"]
            .shift(-self.freqai_info["feature_parameters"]["label_period_candles"])
            .rolling(self.freqai_info["feature_parameters"]["label_period_candles"])
            .mean()
            / dataframe["close"]
            - 1
        )

        # Classifiers are typically set up with strings as targets:
        # 分类器通常使用字符串作为目标来设置：
        # df['&s-up_or_down'] = np.where( df["close"].shift(-100) >
        # df['&s-up_or_down'] = np.where( df["close"].shift(-100) >
        #                                 df["close"], 'up', 'down')
        # df["关闭"], '向上', '向下')

        # If user wishes to use multiple targets, they can add more by
        # 如果用户希望使用多个目标，他们可以通过添加更多目标
        # appending more columns with '&'. User should keep in mind that multi targets
        # 使用“&”附加更多列。用户应记住，多目标
        # requires a multioutput prediction model such as
        # 需要一个多输出预测模型，例如
        # freqai/prediction_models/LightGBMClassifierMultiTarget.py,
        # freqai/prediction_models/LightGBMClassifierMultiTarget.py,
        # freqtrade trade --freqaimodel LightGBMClassifierMultiTarget
        # freqtrade 贸易 --freqaimodel LightGBMClassifierMultiTarget

        # df["&-s_range"] = (
        # df["&-s_range"] = (
        #     df["close"]
        # df["关闭"]
        #     .shift(-self.freqai_info["feature_parameters"]["label_period_candles"])
        # .shift(-self.freqai_info["feature_parameters"]["label_period_candles"])
        #     .rolling(self.freqai_info["feature_parameters"]["label_period_candles"])
        # .rolling(self.freqai_info["feature_parameters"]["label_period_candles"])
        #     .max()
        # 。最大限度（）
        #     -
        #     df["close"]
        # df["关闭"]
        #     .shift(-self.freqai_info["feature_parameters"]["label_period_candles"])
        # .shift(-self.freqai_info["feature_parameters"]["label_period_candles"])
        #     .rolling(self.freqai_info["feature_parameters"]["label_period_candles"])
        # .rolling(self.freqai_info["feature_parameters"]["label_period_candles"])
        #     .min()
        # .min()
        # )

        return dataframe

    def populate_indicators(self, dataframe: DataFrame, metadata: dict) -> DataFrame:
        # All indicators must be populated by feature_engineering_*() functions
        # 所有指标必须由 feature_engineering_*() 函数填充

        # the model will return all labels created by user in `set_freqai_targets()`
        # 该模型将返回用户在“set_freqai_targets()”中创建的所有标签
        # (& appended targets), an indication of whether or not the prediction should be accepted,
        # （及附加目标），指示是否应接受预测，
        # the target mean/std values for each of the labels created by user in
        # 用户创建的每个标签的目标平均值/标准值
        # `set_freqai_targets()` for each training period.
        # 每个训练周期的“set_freqai_targets()”。

        dataframe = self.freqai.start(dataframe, metadata, self)

        return dataframe

    def populate_entry_trend(self, df: DataFrame, metadata: dict) -> DataFrame:
        enter_long_conditions = [
            df["do_predict"] == 1,
            df["&-s_close"] > 0.01,
        ]

        if enter_long_conditions:
            df.loc[
                reduce(lambda x, y: x & y, enter_long_conditions), ["enter_long", "enter_tag"]
            ] = (1, "long")

        enter_short_conditions = [
            df["do_predict"] == 1,
            df["&-s_close"] < -0.01,
        ]

        if enter_short_conditions:
            df.loc[
                reduce(lambda x, y: x & y, enter_short_conditions), ["enter_short", "enter_tag"]
            ] = (1, "short")

        return df

    def populate_exit_trend(self, df: DataFrame, metadata: dict) -> DataFrame:
        exit_long_conditions = [df["do_predict"] == 1, df["&-s_close"] < 0]
        if exit_long_conditions:
            df.loc[reduce(lambda x, y: x & y, exit_long_conditions), "exit_long"] = 1

        exit_short_conditions = [df["do_predict"] == 1, df["&-s_close"] > 0]
        if exit_short_conditions:
            df.loc[reduce(lambda x, y: x & y, exit_short_conditions), "exit_short"] = 1

        return df

    def confirm_trade_entry(
        self,
        pair: str,
        order_type: str,
        amount: float,
        rate: float,
        time_in_force: str,
        current_time,
        entry_tag,
        side: str,
        **kwargs,
    ) -> bool:
        df, _ = self.dp.get_analyzed_dataframe(pair, self.timeframe)
        last_candle = df.iloc[-1].squeeze()

        if side == "long":
            if rate > (last_candle["close"] * (1 + 0.0025)):
                return False
        else:
            if rate < (last_candle["close"] * (1 - 0.0025)):
                return False

        return True
