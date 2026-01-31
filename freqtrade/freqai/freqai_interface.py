import logging
import threading
import time
from abc import ABC, abstractmethod
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import datasieve.transforms as ds
import numpy as np
import pandas as pd
import psutil
from datasieve.pipeline import Pipeline
from datasieve.transforms import SKLearnWrapper
from numpy.typing import NDArray
from pandas import DataFrame
from sklearn.preprocessing import MinMaxScaler

from freqtrade.configuration import TimeRange
from freqtrade.constants import DOCS_LINK, Config
from freqtrade.data.dataprovider import DataProvider
from freqtrade.enums import RunMode
from freqtrade.exceptions import OperationalException
from freqtrade.exchange import timeframe_to_seconds
from freqtrade.freqai.data_drawer import FreqaiDataDrawer
from freqtrade.freqai.data_kitchen import FreqaiDataKitchen
from freqtrade.freqai.utils import get_tb_logger, plot_feature_importance, record_params
from freqtrade.strategy.interface import IStrategy


pd.options.mode.chained_assignment = None
logger = logging.getLogger(__name__)


class IFreqaiModel(ABC):
    """
    Class containing all tools for training and prediction in the strategy.
    包含策略中用于训练和预测的所有工具的类。
    Base*PredictionModels inherit from this class.
    Base*PredictionModels 继承自此类。

    Record of contribution:
    贡献记录：
    FreqAI was developed by a group of individuals who all contributed specific skillsets to the
    FreqAI 是由一群人开发的，他们都为该领域贡献了特定的技能。
    project.
    项目。

    Conception and software development:
    构思和软件开发：
    Robert Caulk @robcaulk
    罗伯特考克@robcaulk

    Theoretical brainstorming:
    理论头脑风暴：
    Elin Törnquist @th0rntwig
    艾琳·托奎斯特@th0rntwig

    Code review, software architecture brainstorming:
    代码审查、软件架构头脑风暴：
    @xmatthias
    @xmatthias

    Beta testing and bug reporting:
    Beta 测试和错误报告：
    @bloodhunter4rc, Salah Lamkadem @ikonx, @ken11o2, @longyu, @paranoidandy, @smidelis, @smarm
    @bloodhunter4rc、Salah Lamkadem @ikonx、@ken11o2、@longyu、@paranoidandy、@smidelis、@smarm
    Juha Nykänen @suikula, Wagner Costa @wagnercosta, Johan Vlugt @Jooopieeert
    Juha Nykänen @suikula、瓦格纳·科斯塔 @wagnercosta、Johan Vlugt @Jooopieeert
    """

    def __init__(self, config: Config) -> None:
        self.config = config
        self.assert_config(self.config)
        self.freqai_info: dict[str, Any] = config["freqai"]
        self.data_split_parameters: dict[str, Any] = config.get("freqai", {}).get(
            "data_split_parameters", {}
        )
        self.model_training_parameters: dict[str, Any] = config.get("freqai", {}).get(
            "model_training_parameters", {}
        )
        self.identifier: str = self.freqai_info.get("identifier", "no_id_provided")
        self.retrain = False
        self.first = True
        self.set_full_path()
        self.save_backtest_models: bool = self.freqai_info.get("save_backtest_models", True)
        if self.save_backtest_models:
            logger.info("Backtesting module configured to save all models.")

        self.dd = FreqaiDataDrawer(Path(self.full_path), self.config)
        # set current candle to arbitrary historical date
        # 将当前K线设置为任意历史日期
        self.current_candle: datetime = datetime.fromtimestamp(637887600, tz=UTC)
        self.dd.current_candle = self.current_candle
        self.scanning = False
        self.ft_params = self.freqai_info["feature_parameters"]
        self.corr_pairlist: list[str] = self.ft_params.get("include_corr_pairlist", [])
        self.keras: bool = self.freqai_info.get("keras", False)
        if self.keras and self.ft_params.get("DI_threshold", 0):
            self.ft_params["DI_threshold"] = 0
            logger.warning("DI threshold is not configured for Keras models yet. Deactivating.")

        self.CONV_WIDTH = self.freqai_info.get("conv_width", 1)
        self.class_names: list[str] = []  # used in classification subclasses
        # 用于分类子类
        self.pair_it = 0
        self.pair_it_train = 0
        self.total_pairs = len(self.config.get("exchange", {}).get("pair_whitelist"))
        self.train_queue = self._set_train_queue()
        self.inference_time: float = 0
        self.train_time: float = 0
        self.begin_time: float = 0
        self.begin_time_train: float = 0
        self.base_tf_seconds = timeframe_to_seconds(self.config["timeframe"])
        self.continual_learning = self.freqai_info.get("continual_learning", False)
        self.plot_features = self.ft_params.get("plot_feature_importances", 0)
        self.corr_dataframes: dict[str, DataFrame] = {}
        # get_corr_dataframes is controlling the caching of corr_dataframes
        # get_corr_dataframes 正在控制 corr_dataframes 的缓存
        # for improved performance. Careful with this boolean.
        # 以提高性能。小心这个布尔值。
        self.get_corr_dataframes: bool = True
        self._threads: list[threading.Thread] = []
        self._stop_event = threading.Event()
        self.metadata: dict[str, Any] = self.dd.load_global_metadata_from_disk()
        self.data_provider: DataProvider | None = None
        self.max_system_threads = max(int(psutil.cpu_count() * 2 - 2), 1)
        self.can_short = True  # overridden in start() with strategy.can_short
        # 在start()中用strategy.can_short覆盖
        self.model: Any = None
        if self.ft_params.get("principal_component_analysis", False) and self.continual_learning:
            self.ft_params.update({"principal_component_analysis": False})
            logger.warning("User tried to use PCA with continual learning. Deactivating PCA.")
        self.activate_tensorboard: bool = self.freqai_info.get("activate_tensorboard", True)

        record_params(config, self.full_path)

    def __getstate__(self):
        """
        Return an empty state to be pickled in hyperopt
        返回一个空状态以在 hyperopt 中进行 pickle
        """
        return {}

    def assert_config(self, config: Config) -> None:
        if not config.get("freqai", {}):
            raise OperationalException("No freqai parameters found in configuration file.")

    def start(self, dataframe: DataFrame, metadata: dict, strategy: IStrategy) -> DataFrame:
        """
        Entry point to the FreqaiModel from a specific pair, it will train a new model if
        来自特定对的 FreqAIModel 的入口点，如果满足以下条件，它将训练一个新模型：
        necessary before making the prediction.
        在做出预测之前是必要的。

        :param dataframe: Full dataframe coming from strategy - it contains entire
        中文：dataframe：来自策略的完整数据框 - 它包含整个
                           backtesting timerange + additional historical data necessary to train
                           回测时间范围+训练所需的额外历史数据
        the model.
        模型。
        :param metadata: pair metadata coming from strategy.
        中文：metadata：来自策略的配对元数据。
        :param strategy: Strategy to train on
        中文：strategy：训练策略
        """
        self.live = strategy.dp.runmode in (RunMode.DRY_RUN, RunMode.LIVE)
        self.dd.set_pair_dict_info(metadata)
        self.data_provider = strategy.dp
        self.can_short = strategy.can_short

        if self.live:
            self.inference_timer("start")
            self.dk = FreqaiDataKitchen(self.config, self.live, metadata["pair"])
            dk = self.start_live(dataframe, metadata, strategy, self.dk)
            dataframe = dk.remove_features_from_df(dk.return_dataframe)

        # For backtesting, each pair enters and then gets trained for each window along the
        # 对于回溯测试，每对输入，然后针对每个窗口进行训练
        # sliding window defined by "train_period_days" (training window) and "live_retrain_hours"
        # 由“train_period_days”（训练窗口）和“live_retrain_hours”定义的滑动窗口
        # (backtest window, i.e. window immediately following the training window).
        # （回测窗口，即紧随训练窗口之后的窗口）。
        # FreqAI slides the window and sequentially builds the backtesting results before returning
        # FreqAI滑动窗口并依次构建回测结果然后返回
        # the concatenated results for the full backtesting period back to the strategy.
        # 将整个回测期间的串联结果返回到策略。
        else:
            self.dk = FreqaiDataKitchen(self.config, self.live, metadata["pair"])
            if not self.config.get("freqai_backtest_live_models", False):
                logger.info(f"Training {len(self.dk.training_timeranges)} timeranges")
                dk = self.start_backtesting(dataframe, metadata, self.dk, strategy)
                dataframe = dk.remove_features_from_df(dk.return_dataframe)
            else:
                logger.info("Backtesting using historic predictions (live models)")
                dk = self.start_backtesting_from_historic_predictions(dataframe, metadata, self.dk)
                dataframe = dk.return_dataframe

        self.clean_up()
        if self.live:
            self.inference_timer("stop", metadata["pair"])

        return dataframe

    def clean_up(self):
        """
        Objects that should be handled by GC already between coins, but
        硬币之间已经应该由 GC 处理的对象，但是
        are explicitly shown here to help demonstrate the non-persistence of these
        在这里明确显示，以帮助证明这些的不持久性
        objects.
        对象。
        """
        self.model = None
        self.dk = None

    def _on_stop(self):
        """
        Callback for Subclasses to override to include logic for shutting down resources
        子类的回调要覆盖以包含关闭资源的逻辑
        when SIGINT is sent.
        当发送 SIGINT 时。
        """
        self.dd.save_historic_predictions_to_disk()
        return

    def shutdown(self):
        """
        Cleans up threads on Shutdown, set stop event. Join threads to wait
        清理关闭时的线程，设置停止事件。加入线程等待
        for current training iteration.
        对于当前的训练迭代。
        """
        logger.info("Stopping FreqAI")
        self._stop_event.set()

        self.data_provider = None
        self._on_stop()

        if self.freqai_info.get("wait_for_training_iteration_on_reload", True):
            logger.info("Waiting on Training iteration")
            for _thread in self._threads:
                _thread.join()
        else:
            logger.warning(
                "Breaking current training iteration because "
                "you set wait_for_training_iteration_on_reload to "
                " False."
            )

    def start_scanning(self, *args, **kwargs) -> None:
        """
        Start `self._start_scanning` in a separate thread
        在单独的线程中启动“self._start_scanning”
        """
        _thread = threading.Thread(target=self._start_scanning, args=args, kwargs=kwargs)
        self._threads.append(_thread)
        _thread.start()

    def _start_scanning(self, strategy: IStrategy) -> None:
        """
        Function designed to constantly scan pairs for retraining on a separate thread (intracandle)
        旨在不断扫描对以在单独线程（intracandle）上进行重新训练的功能
        to improve model youth. This function is agnostic to data preparation/collection/storage,
        提高模范青年水平。此功能与数据准备/收集/存储无关，
        it simply trains on what ever data is available in the self.dd.
        它只是根据 self.dd 中可用的数据进行训练。
        :param strategy: IStrategy = The user defined strategy class
        中文：strategy：IStrategy = 用户定义的策略类
        """
        while not self._stop_event.is_set():
            time.sleep(1)

            if not self.train_queue:
                continue

            pair = self.train_queue[0]

            # ensure pair is available in dp
            # 确保 dp 中可用
            if pair not in strategy.dp.current_whitelist():
                self.train_queue.popleft()
                logger.warning(f"{pair} not in current whitelist, removing from train queue.")
                continue

            (_, trained_timestamp) = self.dd.get_pair_dict_info(pair)

            dk = FreqaiDataKitchen(self.config, self.live, pair)
            (
                retrain,
                new_trained_timerange,
                data_load_timerange,
            ) = dk.check_if_new_training_required(trained_timestamp)

            if retrain:
                self.train_timer("start")
                dk.set_paths(pair, new_trained_timerange.stopts)
                try:
                    self.extract_data_and_train_model(
                        new_trained_timerange, pair, strategy, dk, data_load_timerange
                    )
                except Exception as msg:
                    logger.exception(
                        f"Training {pair} raised exception {msg.__class__.__name__}. "
                        f"Message: {msg}, skipping."
                    )

                self.train_timer("stop", pair)

                # only rotate the queue after the first has been trained.
                # 仅在第一个队列训练完成后轮换队列。
                self.train_queue.rotate(-1)

                self.dd.save_historic_predictions_to_disk()
                if self.freqai_info.get("write_metrics_to_disk", False):
                    self.dd.save_metric_tracker_to_disk()

    def start_backtesting(
        self, dataframe: DataFrame, metadata: dict, dk: FreqaiDataKitchen, strategy: IStrategy
    ) -> FreqaiDataKitchen:
        """
        The main broad execution for backtesting. For backtesting, each pair enters and then gets
        回测的主要广泛执行。对于回测，每对输入然后得到
        trained for each window along the sliding window defined by "train_period_days"
        沿着“train_period_days”定义的滑动窗口对每个窗口进行训练
        (training window) and "backtest_period_days" (backtest window, i.e. window immediately
        （训练窗口）和“backtest_period_days”（回测窗口，即立即窗口
        following the training window). FreqAI slides the window and sequentially builds
        遵循训练窗口）。 FreqAI滑动窗口并依次构建
        the backtesting results before returning the concatenated results for the full
        返回完整的串联结果之前的回测结果
        backtesting period back to the strategy.
        回测期回到策略。
        :param dataframe: DataFrame = strategy passed dataframe
        中文：dataframe：DataFrame = 策略传递的数据帧
        :param metadata: Dict = pair metadata
        中文：metadata：字典=元数据对
        :param dk: FreqaiDataKitchen = Data management/analysis tool associated to present pair only
        中文：dk：FreqAIDataKitchen = 仅与当前配对相关的数据管理/分析工具
        :param strategy: Strategy to train on
        中文：strategy：训练策略
        :return:
        中文：：返回：
            FreqaiDataKitchen = Data management/analysis tool associated to present pair only
            FreqAIDataKitchen = 仅与当前配对相关的数据管理/分析工具
        """

        self.pair_it += 1
        train_it = 0
        pair = metadata["pair"]
        populate_indicators = True
        check_features = True
        # Loop enforcing the sliding window training/backtesting paradigm
        # 循环执行滑动窗口训练/回测范例
        # tr_train is the training time range e.g. 1 historical month
        # tr_train 是训练时间范围，例如1 个历史月份
        # tr_backtest is the backtesting time range e.g. the week directly
        # tr_backtest 是回测时间范围，例如直接一周
        # following tr_train. Both of these windows slide through the
        # 跟随 tr_train.这两个窗口都滑过
        # entire backtest
        # 整个回测
        for tr_train, tr_backtest in zip(
            dk.training_timeranges, dk.backtesting_timeranges, strict=False
        ):
            (_, _) = self.dd.get_pair_dict_info(pair)
            train_it += 1
            total_trains = len(dk.backtesting_timeranges)
            self.training_timerange = tr_train
            len_backtest_df = len(
                dataframe.loc[
                    (dataframe["date"] >= tr_backtest.startdt)
                    & (dataframe["date"] < tr_backtest.stopdt),
                    :,
                ]
            )

            if not self.ensure_data_exists(len_backtest_df, tr_backtest, pair):
                continue

            self.log_backtesting_progress(tr_train, pair, train_it, total_trains)

            timestamp_model_id = int(tr_train.stopts)
            if dk.backtest_live_models:
                timestamp_model_id = int(tr_backtest.startts)

            dk.set_paths(pair, timestamp_model_id)

            dk.set_new_model_names(pair, timestamp_model_id)

            if dk.check_if_backtest_prediction_is_valid(len_backtest_df):
                if check_features:
                    self.dd.load_metadata(dk)
                    df_fts = self.dk.use_strategy_to_populate_indicators(
                        strategy, prediction_dataframe=dataframe.tail(1), pair=pair
                    )
                    df_fts = dk.remove_special_chars_from_feature_names(df_fts)
                    dk.find_features(df_fts)
                    self.check_if_feature_list_matches_strategy(dk)
                    check_features = False
                append_df = dk.get_backtesting_prediction()
                dk.append_predictions(append_df)
            else:
                if populate_indicators:
                    dataframe = self.dk.use_strategy_to_populate_indicators(
                        strategy, prediction_dataframe=dataframe, pair=pair
                    )
                    populate_indicators = False

                dataframe_base_train = dataframe.loc[dataframe["date"] < tr_train.stopdt, :]
                dataframe_base_train = strategy.set_freqai_targets(
                    dataframe_base_train, metadata=metadata
                )
                dataframe_base_backtest = dataframe.loc[dataframe["date"] < tr_backtest.stopdt, :]
                dataframe_base_backtest = strategy.set_freqai_targets(
                    dataframe_base_backtest, metadata=metadata
                )

                tr_train = dk.buffer_timerange(tr_train)

                dataframe_train = dk.slice_dataframe(tr_train, dataframe_base_train)
                dataframe_backtest = dk.slice_dataframe(tr_backtest, dataframe_base_backtest)

                dataframe_train = dk.remove_special_chars_from_feature_names(dataframe_train)
                dataframe_backtest = dk.remove_special_chars_from_feature_names(dataframe_backtest)
                dk.get_unique_classes_from_labels(dataframe_train)

                if not self.model_exists(dk):
                    dk.find_features(dataframe_train)
                    dk.find_labels(dataframe_train)

                    try:
                        self.tb_logger = get_tb_logger(
                            self.dd.model_type, dk.data_path, self.activate_tensorboard
                        )
                        self.model = self.train(dataframe_train, pair, dk)
                        self.tb_logger.close()
                    except Exception as msg:
                        logger.warning(
                            f"Training {pair} raised exception {msg.__class__.__name__}. "
                            f"Message: {msg}, skipping.",
                            exc_info=True,
                        )
                        self.model = None

                    self.dd.pair_dict[pair]["trained_timestamp"] = int(tr_train.stopts)
                    if self.plot_features and self.model is not None:
                        plot_feature_importance(self.model, pair, dk, self.plot_features)
                    if self.save_backtest_models and self.model is not None:
                        logger.info("Saving backtest model to disk.")
                        self.dd.save_data(self.model, pair, dk)
                    else:
                        logger.info("Saving metadata to disk.")
                        self.dd.save_metadata(dk)
                else:
                    self.model = self.dd.load_data(pair, dk)

                pred_df, do_preds = self.predict(dataframe_backtest, dk)
                append_df = dk.get_predictions_to_append(pred_df, do_preds, dataframe_backtest)
                dk.append_predictions(append_df)
                dk.save_backtesting_prediction(append_df)

        self.backtesting_fit_live_predictions(dk)
        dk.fill_predictions(dataframe)

        return dk

    def start_live(
        self, dataframe: DataFrame, metadata: dict, strategy: IStrategy, dk: FreqaiDataKitchen
    ) -> FreqaiDataKitchen:
        """
        The main broad execution for dry/live. This function will check if a retraining should be
        主要广泛执行干/活。该函数将检查是否应该重新训练
        performed, and if so, retrain and reset the model.
        执行，如果是，则重新训练并重置模型。
        :param dataframe: DataFrame = strategy passed dataframe
        中文：dataframe：DataFrame = 策略传递的数据帧
        :param metadata: Dict = pair metadata
        中文：metadata：字典=元数据对
        :param strategy: IStrategy = currently employed strategy
        中文：strategy：IStrategy = 当前采用的策略
        dk: FreqaiDataKitchen = Data management/analysis tool associated to present pair only
        dk：FreqAIDataKitchen = 仅与当前对关联的数据管理/分析工具
        :returns:
        中文：：返回：
        dk: FreqaiDataKitchen = Data management/analysis tool associated to present pair only
        dk：FreqAIDataKitchen = 仅与当前对关联的数据管理/分析工具
        """

        if not strategy.process_only_new_candles:
            raise OperationalException(
                "You are trying to use a FreqAI strategy with "
                "process_only_new_candles = False. This is not supported "
                "by FreqAI, and it is therefore aborting."
            )

        # get the model metadata associated with the current pair
        # 获取与当前对关联的模型元数据
        (_, trained_timestamp) = self.dd.get_pair_dict_info(metadata["pair"])

        # append the historic data once per round
        # 每轮追加一次历史数据
        if self.dd.historic_data:
            self.dd.update_historic_data(strategy, dk)
            logger.debug(f"Updating historic data on pair {metadata['pair']}")
            self.track_current_candle()

        (_, new_trained_timerange, data_load_timerange) = dk.check_if_new_training_required(
            trained_timestamp
        )
        dk.set_paths(metadata["pair"], new_trained_timerange.stopts)

        # load candle history into memory if it is not yet.
        # 如果尚未将K线历史记录加载到内存中。
        if not self.dd.historic_data:
            self.dd.load_all_pair_histories(data_load_timerange, dk)

        if not self.scanning:
            self.scanning = True
            self.start_scanning(strategy)

        # load the model and associated data into the data kitchen
        # 将模型和关联数据加载到数据厨房中
        self.model = self.dd.load_data(metadata["pair"], dk)

        dataframe = dk.use_strategy_to_populate_indicators(
            strategy,
            prediction_dataframe=dataframe,
            pair=metadata["pair"],
            do_corr_pairs=self.get_corr_dataframes,
        )

        if not self.model:
            logger.warning(
                f"No model ready for {metadata['pair']}, returning null values to strategy."
            )
            self.dd.return_null_values_to_strategy(dataframe, dk)
            return dk

        if self.corr_pairlist:
            dataframe = self.cache_corr_pairlist_dfs(dataframe, dk)

        dk.find_labels(dataframe)

        self.build_strategy_return_arrays(dataframe, dk, metadata["pair"], trained_timestamp)

        return dk

    def build_strategy_return_arrays(
        self, dataframe: DataFrame, dk: FreqaiDataKitchen, pair: str, trained_timestamp: int
    ) -> None:
        # hold the historical predictions in memory so we are sending back
        # 将历史预测保存在内存中，以便我们发回
        # correct array to strategy
        # 正确排列策略

        if pair not in self.dd.model_return_values:
            # first predictions are made on entire historical candle set coming from strategy. This
            # 第一个预测是根据策略对整个历史K线组做出的。这个
            # allows FreqUI to show full return values.
            # 允许 FreqUI 显示完整的返回值。
            pred_df, do_preds = self.predict(dataframe, dk)
            if pair not in self.dd.historic_predictions:
                self.set_initial_historic_predictions(pred_df, dk, pair, dataframe)
            self.dd.set_initial_return_values(pair, pred_df, dataframe)

            dk.return_dataframe = self.dd.attach_return_values_to_return_dataframe(pair, dataframe)
            return
        elif self.dk.check_if_model_expired(trained_timestamp):
            pred_df = DataFrame(np.zeros((2, len(dk.label_list))), columns=dk.label_list)
            do_preds = np.ones(2, dtype=np.int_) * 2
            dk.DI_values = np.zeros(2)
            logger.warning(
                f"Model expired for {pair}, returning null values to strategy. Strategy "
                "construction should take care to consider this event with "
                "prediction == 0 and do_predict == 2"
            )
        else:
            # remaining predictions are made only on the most recent candles for performance and
            # 其余的预测仅针对最近的K线进行，以了解性能和
            # historical accuracy reasons.
            # 历史准确性原因。
            pred_df, do_preds = self.predict(dataframe.iloc[-self.CONV_WIDTH :], dk, first=False)

        if self.freqai_info.get("fit_live_predictions_candles", 0) and self.live:
            self.fit_live_predictions(dk, pair)
        self.dd.append_model_predictions(pair, pred_df, do_preds, dk, dataframe)
        dk.return_dataframe = self.dd.attach_return_values_to_return_dataframe(pair, dataframe)

        return

    def check_if_feature_list_matches_strategy(self, dk: FreqaiDataKitchen) -> None:
        """
        Ensure user is passing the proper feature set if they are reusing an `identifier` pointing
        确保用户在重用“标识符”指向时传递正确的功能集
        to a folder holding existing models.
        到保存现有模型的文件夹。
        :param dataframe: DataFrame = strategy provided dataframe
        中文：dataframe：DataFrame = 策略提供的数据框
        :param dk: FreqaiDataKitchen = non-persistent data container/analyzer for
        中文：dk：FreqAIDataKitchen = 非持久数据容器/分析器
                   current coin/bot loop
                   当前的硬币/机器人循环
        """

        if dk.training_features_list != dk.data["training_features_list"]:
            raise OperationalException(
                "Trying to access pretrained model with `identifier` "
                "but found different features furnished by current strategy. "
                "Change `identifier` to train from scratch, or ensure the "
                "strategy is furnishing the same features as the pretrained "
                "model. In case of --strategy-list, please be aware that FreqAI "
                "requires all strategies to maintain identical "
                "feature_engineering_* functions"
            )

    def define_data_pipeline(self, threads=-1) -> Pipeline:
        ft_params = self.freqai_info["feature_parameters"]
        pipe_steps = [
            ("const", ds.VarianceThreshold(threshold=0)),
            ("scaler", SKLearnWrapper(MinMaxScaler(feature_range=(-1, 1)))),
        ]

        if ft_params.get("principal_component_analysis", False):
            pipe_steps.append(("pca", ds.PCA(n_components=0.999)))
            pipe_steps.append(
                ("post-pca-scaler", SKLearnWrapper(MinMaxScaler(feature_range=(-1, 1))))
            )

        if ft_params.get("use_SVM_to_remove_outliers", False):
            svm_params = ft_params.get("svm_params", {"shuffle": False, "nu": 0.01})
            pipe_steps.append(("svm", ds.SVMOutlierExtractor(**svm_params)))

        di = ft_params.get("DI_threshold", 0)
        if di:
            pipe_steps.append(("di", ds.DissimilarityIndex(di_threshold=di, n_jobs=threads)))

        if ft_params.get("use_DBSCAN_to_remove_outliers", False):
            pipe_steps.append(("dbscan", ds.DBSCAN(n_jobs=threads)))

        sigma = self.freqai_info["feature_parameters"].get("noise_standard_deviation", 0)
        if sigma:
            pipe_steps.append(("noise", ds.Noise(sigma=sigma)))

        return Pipeline(pipe_steps)

    def define_label_pipeline(self, threads=-1) -> Pipeline:
        label_pipeline = Pipeline([("scaler", SKLearnWrapper(MinMaxScaler(feature_range=(-1, 1))))])

        return label_pipeline

    def model_exists(self, dk: FreqaiDataKitchen) -> bool:
        """
        Given a pair and path, check if a model already exists
        给定一对和路径，检查模型是否已存在
        :param pair: pair e.g. BTC/USD
        中文：pair：配对，例如比特币/美元
        :param path: path to model
        中文：path：模型路径
        :return:
        中文：：返回：
        :boolean: whether the model file exists or not.
        中文：:boolean: 模型文件是否存在。
        """
        if self.dd.model_type == "joblib":
            file_type = ".joblib"
        elif self.dd.model_type in ["stable_baselines3", "sb3_contrib", "pytorch"]:
            file_type = ".zip"

        path_to_modelfile = Path(dk.data_path / f"{dk.model_filename}_model{file_type}")
        file_exists = path_to_modelfile.is_file()
        if file_exists:
            logger.info("Found model at %s", dk.data_path / dk.model_filename)
        else:
            logger.info("Could not find model at %s", dk.data_path / dk.model_filename)
        return file_exists

    def set_full_path(self) -> None:
        """
        Creates and sets the full path for the identifier
        创建并设置标识符的完整路径
        """
        self.full_path = Path(self.config["user_data_dir"] / "models" / f"{self.identifier}")
        self.full_path.mkdir(parents=True, exist_ok=True)

    def extract_data_and_train_model(
        self,
        new_trained_timerange: TimeRange,
        pair: str,
        strategy: IStrategy,
        dk: FreqaiDataKitchen,
        data_load_timerange: TimeRange,
    ):
        """
        Retrieve data and train model.
        检索数据并训练模型。
        :param new_trained_timerange: TimeRange = the timerange to train the model on
        中文：new_trained_timerange：TimeRange = 训练模型的时间范围
        :param metadata: dict = strategy provided metadata
        中文：metadata：dict = 策略提供的元数据
        :param strategy: IStrategy = user defined strategy object
        中文：strategy：IStrategy = 用户定义的策略对象
        :param dk: FreqaiDataKitchen = non-persistent data container for current coin/loop
        中文：dk：FreqAIDataKitchen = 当前硬币/循环的非持久数据容器
        :param data_load_timerange: TimeRange = the amount of data to be loaded
        中文：data_load_timerange：TimeRange = 要加载的数据量
                                    for populating indicators
                                    用于填充指标
                                    (larger than new_trained_timerange so that
                                    （大于 new_trained_timerange 以便
                                    new_trained_timerange does not contain any NaNs)
                                    new_trained_timerange 不包含任何 NaN）
        """

        corr_dataframes, base_dataframes = self.dd.get_base_and_corr_dataframes(
            data_load_timerange, pair, dk
        )

        unfiltered_dataframe = dk.use_strategy_to_populate_indicators(
            strategy, corr_dataframes=corr_dataframes, base_dataframes=base_dataframes, pair=pair
        )

        trained_timestamp = new_trained_timerange.stopts

        buffered_timerange = dk.buffer_timerange(new_trained_timerange)

        unfiltered_dataframe = dk.slice_dataframe(buffered_timerange, unfiltered_dataframe)

        # find the features indicated by strategy and store in datakitchen
        # 找到策略指示的特征并存储在datakitchen中
        dk.find_features(unfiltered_dataframe)
        dk.find_labels(unfiltered_dataframe)

        self.tb_logger = get_tb_logger(self.dd.model_type, dk.data_path, self.activate_tensorboard)
        model = self.train(unfiltered_dataframe, pair, dk)
        self.tb_logger.close()

        self.dd.pair_dict[pair]["trained_timestamp"] = trained_timestamp
        dk.set_new_model_names(pair, trained_timestamp)
        self.dd.save_data(model, pair, dk)

        if self.plot_features:
            plot_feature_importance(model, pair, dk, self.plot_features)

        self.dd.purge_old_models()

    def set_initial_historic_predictions(
        self, pred_df: DataFrame, dk: FreqaiDataKitchen, pair: str, strat_df: DataFrame
    ) -> None:
        """
        This function is called only if the datadrawer failed to load an
        仅当 datadrawer 加载失败时才调用此函数
        existing set of historic predictions. In this case, it builds
        现有的一组历史预测。在这种情况下，它构建
        the structure and sets fake predictions off the first training
        结构并在第一次训练中设置虚假预测
        data. After that, FreqAI will append new real predictions to the
        数据。之后，FreqAI 会将新的真实预测附加到
        set of historic predictions.
        一系列历史性预测。

        These values are used to generate live statistics which can be used
        这些值用于生成可以使用的实时统计数据
        in the strategy for adaptive values. E.g. &*_mean/std are quantities
        在适应性价值策略中。例如。 &*_mean/std 是数量
        that can computed based on live predictions from the set of historical
        可以根据历史数据集中的实时预测进行计算
        predictions. Those values can be used in the user strategy to better
        预测。这些值可以在用户策略中使用，以更好地
        assess prediction rarity, and thus wait for probabilistically favorable
        评估预测的稀有性，从而等待概率上有利的
        entries relative to the live historical predictions.
        与实时历史预测相关的条目。

        If the user reuses an identifier on a subsequent instance,
        如果用户在后续实例中重复使用标识符，
        this function will not be called. In that case, "real" predictions
        该函数将不会被调用。在这种情况下，“真实”的预测
        will be appended to the loaded set of historic predictions.
        将被附加到加载的历史预测集中。
        :param pred_df: DataFrame = the dataframe containing the predictions coming
        中文：pred_df：DataFrame = 包含即将到来的预测的数据帧
            out of a model
            脱离模型
        :param dk: FreqaiDataKitchen = object containing methods for data analysis
        中文：dk：FreqAIDataKitchen = 包含数据分析方法的对象
        :param pair: str = current pair
        中文：pair：str = 当前对
        :param strat_df: DataFrame = dataframe coming from strategy
        中文：strat_df：DataFrame = 来自策略的数据帧
        """

        self.dd.historic_predictions[pair] = pred_df
        hist_preds_df = self.dd.historic_predictions[pair]

        self.set_start_dry_live_date(strat_df)

        for label in hist_preds_df.columns:
            if hist_preds_df[label].dtype == object:
                continue
            hist_preds_df[f"{label}_mean"] = 0
            hist_preds_df[f"{label}_std"] = 0

        hist_preds_df["do_predict"] = 0

        if self.freqai_info["feature_parameters"].get("DI_threshold", 0) > 0:
            hist_preds_df["DI_values"] = 0

        for return_str in dk.data["extra_returns_per_train"]:
            hist_preds_df[return_str] = dk.data["extra_returns_per_train"][return_str]

        hist_preds_df["high_price"] = strat_df["high"]
        hist_preds_df["low_price"] = strat_df["low"]
        hist_preds_df["close_price"] = strat_df["close"]
        hist_preds_df["date_pred"] = strat_df["date"]

    def fit_live_predictions(self, dk: FreqaiDataKitchen, pair: str) -> None:
        """
        Fit the labels with a gaussian distribution
        用高斯分布拟合标签
        """
        import scipy as spy

        # add classes from classifier label types if used
        # 从分类器标签类型添加类（如果使用）
        full_labels = dk.label_list + dk.unique_class_list

        num_candles = self.freqai_info.get("fit_live_predictions_candles", 100)
        dk.data["labels_mean"], dk.data["labels_std"] = {}, {}
        for label in full_labels:
            if self.dd.historic_predictions[dk.pair][label].dtype == object:
                continue
            f = spy.stats.norm.fit(self.dd.historic_predictions[dk.pair][label].tail(num_candles))
            dk.data["labels_mean"][label], dk.data["labels_std"][label] = f[0], f[1]

        return

    def inference_timer(self, do: Literal["start", "stop"] = "start", pair: str = ""):
        """
        Timer designed to track the cumulative time spent in FreqAI for one pass through
        计时器旨在跟踪 FreqAI 一次通过所花费的累积时间
        the whitelist. This will check if the time spent is more than 1/4 the time
        白名单。这将检查所花费的时间是否超过 1/4 的时间
        of a single candle, and if so, it will warn the user of degraded performance
        一根K线，如果是这样，它会警告用户性能下降
        """
        if do == "start":
            self.pair_it += 1
            self.begin_time = time.time()
        elif do == "stop":
            end = time.time()
            time_spent = end - self.begin_time
            if self.freqai_info.get("write_metrics_to_disk", False):
                self.dd.update_metric_tracker("inference_time", time_spent, pair)
            self.inference_time += time_spent
            if self.pair_it == self.total_pairs:
                logger.info(
                    f"Total time spent inferencing pairlist {self.inference_time:.2f} seconds"
                )
                self.pair_it = 0
                self.inference_time = 0
        return

    def train_timer(self, do: Literal["start", "stop"] = "start", pair: str = ""):
        """
        Timer designed to track the cumulative time spent training the full pairlist in
        计时器旨在跟踪训练完整配对列表所花费的累积时间
        FreqAI.
        频率人工智能。
        """
        if do == "start":
            self.pair_it_train += 1
            self.begin_time_train = time.time()
        elif do == "stop":
            end = time.time()
            time_spent = end - self.begin_time_train
            if self.freqai_info.get("write_metrics_to_disk", False):
                self.dd.collect_metrics(time_spent, pair)

            self.train_time += time_spent
            if self.pair_it_train == self.total_pairs:
                logger.info(f"Total time spent training pairlist {self.train_time:.2f} seconds")
                self.pair_it_train = 0
                self.train_time = 0
        return

    def get_init_model(self, pair: str) -> Any:
        if pair not in self.dd.model_dictionary or not self.continual_learning:
            init_model = None
        else:
            init_model = self.dd.model_dictionary[pair]
            # Set "fresh" tb_logger - the one in model_dictionary has the writer closed.
            # 设置“新鲜”tb_logger - model_dictionary 中的写入器已关闭。
            init_model.tb_logger = self.tb_logger

        return init_model

    def _set_train_queue(self):
        """
        Sets train queue from existing train timestamps if they exist
        根据现有列车时间戳设置列车队列（如果存在）
        otherwise it sets the train queue based on the provided whitelist.
        否则它会根据提供的白名单设置火车队列。
        """
        current_pairlist = self.config.get("exchange", {}).get("pair_whitelist")
        if not self.dd.pair_dict:
            logger.info(f"Set fresh train queue from whitelist. Queue: {current_pairlist}")
            return deque(current_pairlist)

        best_queue = deque()

        pair_dict_sorted = sorted(
            self.dd.pair_dict.items(), key=lambda k: k[1]["trained_timestamp"]
        )
        for pair in pair_dict_sorted:
            if pair[0] in current_pairlist:
                best_queue.append(pair[0])
        for pair in current_pairlist:
            if pair not in best_queue:
                best_queue.appendleft(pair)

        logger.info(
            f"Set existing queue from trained timestamps. Best approximation queue: {best_queue}"
        )
        return best_queue

    def cache_corr_pairlist_dfs(self, dataframe: DataFrame, dk: FreqaiDataKitchen) -> DataFrame:
        """
        Cache the corr_pairlist dfs to speed up performance for subsequent pairs during the
        缓存 corr_pairlist dfs 以加快后续对的性能
        current candle.
        当前K线。
        :param dataframe: strategy fed dataframe
        中文：dataframe：策略馈送数据框
        :param dk: datakitchen object for current asset
        中文：dk：当前资产的 datakitchen 对象
        :return: dataframe to attach/extract cached corr_pair dfs to/from.
        中文：用于附加/提取缓存的 corr_pair dfs 的数据帧。
        """

        if self.get_corr_dataframes:
            self.corr_dataframes = dk.extract_corr_pair_columns_from_populated_indicators(dataframe)
            if not self.corr_dataframes:
                logger.warning(
                    "Couldn't cache corr_pair dataframes for improved performance. "
                    "Consider ensuring that the full coin/stake, e.g. XYZ/USD, "
                    "is included in the column names when you are creating features "
                    "in `feature_engineering_*` functions."
                )
            self.get_corr_dataframes = not bool(self.corr_dataframes)
        elif self.corr_dataframes:
            dataframe = dk.attach_corr_pair_columns(dataframe, self.corr_dataframes, dk.pair)

        return dataframe

    def track_current_candle(self):
        """
        Checks if the latest candle appended by the datadrawer is
        检查 datadrawer 附加的最新K线是否是
        equivalent to the latest candle seen by FreqAI. If not, it
        相当于 FreqAI 看到的最新K线。如果没有的话，它
        asks to refresh the cached corr_dfs, and resets the pair
        请求刷新缓存的 corr_dfs，并重置该对
        counter.
        柜台。
        """
        if self.dd.current_candle > self.current_candle:
            self.get_corr_dataframes = True
            self.pair_it = 1
            self.current_candle = self.dd.current_candle

    def ensure_data_exists(
        self, len_dataframe_backtest: int, tr_backtest: TimeRange, pair: str
    ) -> bool:
        """
        Check if the dataframe is empty, if not, report useful information to user.
        检查数据框是否为空，如果不是，则向用户报告有用的信息。
        :param len_dataframe_backtest: the len of backtesting dataframe
        中文：len_dataframe_backtest：回测数据框的长度
        :param tr_backtest: current backtesting timerange.
        中文：tr_backtest：当前回测时间范围。
        :param pair: current pair
        中文：pair：当前对
        :return: if the data exists or not
        中文：数据是否存在
        """
        if self.config.get("freqai_backtest_live_models", False) and len_dataframe_backtest == 0:
            logger.info(
                f"No data found for pair {pair} from "
                f"from {tr_backtest.start_fmt} to {tr_backtest.stop_fmt}. "
                "Probably more than one training within the same candle period."
            )
            return False
        return True

    def log_backtesting_progress(
        self, tr_train: TimeRange, pair: str, train_it: int, total_trains: int
    ):
        """
        Log the backtesting progress so user knows how many pairs have been trained and
        记录回测进度，以便用户知道已经训练了多少对以及
        how many more pairs/trains remain.
        还剩下多少对/列车。
        :param tr_train: the training timerange
        中文：tr_train：训练时间范围
        :param train_it: the train iteration for the current pair (the sliding window progress)
        中文：train_it：当前对的训练迭代（滑动窗口进度）
        :param pair: the current pair
        中文：pair：当前对
        :param total_trains: total trains (total number of slides for the sliding window)
        中文：total_trains：总列车数（滑动窗口的滑动总数）
        """
        if not self.config.get("freqai_backtest_live_models", False):
            logger.info(
                f"Training {pair}, {self.pair_it}/{self.total_pairs} pairs"
                f" from {tr_train.start_fmt} "
                f"to {tr_train.stop_fmt}, {train_it}/{total_trains} "
                "trains"
            )

    def backtesting_fit_live_predictions(self, dk: FreqaiDataKitchen):
        """
        Apply fit_live_predictions function in backtesting with a dummy historic_predictions
        使用虚拟的历史预测在回溯测试中应用 fit_live_predictions 函数
        The loop is required to simulate dry/live operation, as it is not possible to predict
        该回路需要模拟干/带电运行，因为无法预测
        the type of logic implemented by the user.
        用户实现的逻辑类型。
        :param dk: datakitchen object
        中文：dk：数据厨房对象
        """
        fit_live_predictions_candles = self.freqai_info.get("fit_live_predictions_candles", 0)
        if fit_live_predictions_candles:
            logger.info("Applying fit_live_predictions in backtesting")
            label_columns = [
                col
                for col in dk.full_df.columns
                if (
                    col.startswith("&")
                    and not (col.startswith("&") and col.endswith("_mean"))
                    and not (col.startswith("&") and col.endswith("_std"))
                    and col not in self.dk.data["extra_returns_per_train"]
                )
            ]

            for index in range(len(dk.full_df)):
                if index >= fit_live_predictions_candles:
                    self.dd.historic_predictions[self.dk.pair] = dk.full_df.iloc[
                        index - fit_live_predictions_candles : index
                    ]
                    self.fit_live_predictions(self.dk, self.dk.pair)
                    for label in label_columns:
                        if dk.full_df[label].dtype == object:
                            continue
                        if "labels_mean" in self.dk.data:
                            dk.full_df.at[index, f"{label}_mean"] = self.dk.data["labels_mean"][
                                label
                            ]
                        if "labels_std" in self.dk.data:
                            dk.full_df.at[index, f"{label}_std"] = self.dk.data["labels_std"][label]

                    for extra_col in self.dk.data["extra_returns_per_train"]:
                        dk.full_df.at[index, f"{extra_col}"] = self.dk.data[
                            "extra_returns_per_train"
                        ][extra_col]

        return

    def update_metadata(self, metadata: dict[str, Any]):
        """
        Update global metadata and save the updated json file
        更新全局元数据并保存更新后的json文件
        :param metadata: new global metadata dict
        中文：metadata：新的全局元数据字典
        """
        self.dd.save_global_metadata_to_disk(metadata)
        self.metadata = metadata

    def set_start_dry_live_date(self, live_dataframe: DataFrame):
        key_name = "start_dry_live_date"
        if key_name not in self.metadata:
            metadata = self.metadata
            metadata[key_name] = int(
                pd.to_datetime(live_dataframe.tail(1)["date"].values[0]).timestamp()
            )
            self.update_metadata(metadata)

    def start_backtesting_from_historic_predictions(
        self, dataframe: DataFrame, metadata: dict, dk: FreqaiDataKitchen
    ) -> FreqaiDataKitchen:
        """
        :param dataframe: DataFrame = strategy passed dataframe
        中文：dataframe：DataFrame = 策略传递的数据帧
        :param metadata: Dict = pair metadata
        中文：metadata：字典=元数据对
        :param dk: FreqaiDataKitchen = Data management/analysis tool associated to present pair only
        中文：dk：FreqAIDataKitchen = 仅与当前配对相关的数据管理/分析工具
        :return:
        中文：：返回：
            FreqaiDataKitchen = Data management/analysis tool associated to present pair only
            FreqAIDataKitchen = 仅与当前配对相关的数据管理/分析工具
        """
        pair = metadata["pair"]
        dk.return_dataframe = dataframe
        saved_dataframe = self.dd.historic_predictions[pair]
        columns_to_drop = list(
            set(saved_dataframe.columns).intersection(dk.return_dataframe.columns)
        )
        dk.return_dataframe = dk.return_dataframe.drop(columns=list(columns_to_drop))
        dk.return_dataframe = pd.merge(
            dk.return_dataframe, saved_dataframe, how="left", left_on="date", right_on="date_pred"
        )
        return dk

    # Following methods which are overridden by user made prediction models.
    # 以下方法被用户创建的预测模型覆盖。
    # See freqai/prediction_models/XGBoostRegressor.py for an example.
    # 有关示例，请参阅 FreqAI/prediction_models/XGBoostRegressor.py。

    @abstractmethod
    def train(self, unfiltered_df: DataFrame, pair: str, dk: FreqaiDataKitchen, **kwargs) -> Any:
        """
        Filter the training data and train a model to it. Train makes heavy use of the datahandler
        过滤训练数据并训练模型。 Train 大量使用数据处理程序
        for storing, saving, loading, and analyzing the data.
        用于存储、保存、加载和分析数据。
        :param unfiltered_df: Full dataframe for the current training period
        中文：unfiltered_df：当前训练期的完整数据框
        :param metadata: pair metadata from strategy.
        中文：metadata：来自策略的配对元数据。
        :return: Trained model which can be used to inference (self.predict)
        中文：可用于推理的训练模型（self.predict）
        """

    @abstractmethod
    def fit(self, data_dictionary: dict[str, Any], dk: FreqaiDataKitchen, **kwargs) -> Any:
        """
        Most regressors use the same function names and arguments e.g. user
        大多数回归器使用相同的函数名称和参数，例如用户
        can drop in LGBMRegressor in place of XGBoostRegressor and all data
        可以放入 LGBMRegressor 代替 XGBoostRegressor 和所有数据
        management will be properly handled by Freqai.
        管理将由 FreqAI 妥善处理。
        :param data_dictionary: Dict = the dictionary constructed by DataHandler to hold
        中文：data_dictionary：Dict = DataHandler构造的字典来保存
                                all the training and test data/labels.
                                所有训练和测试数据/标签。
        """

        return

    @abstractmethod
    def predict(
        self, unfiltered_df: DataFrame, dk: FreqaiDataKitchen, **kwargs
    ) -> tuple[DataFrame, NDArray[np.int_]]:
        """
        Filter the prediction features data and predict with it.
        过滤预测特征数据并用其进行预测。
        :param unfiltered_df: Full dataframe for the current backtest period.
        中文：unfiltered_df：当前回测期间的完整数据帧。
        :param dk: FreqaiDataKitchen = Data management/analysis tool associated to present pair only
        中文：dk：FreqAIDataKitchen = 仅与当前配对相关的数据管理/分析工具
        :param first: boolean = whether this is the first prediction or not.
        中文：first：boolean = 这是否是第一个预测。
        :return:
        中文：：返回：
        :predictions: np.array of predictions
        中文：:predictions: np.预测数组
        :do_predict: np.array of 1s and 0s to indicate places where freqai needed to remove
        中文：:do_predict: np.array 的 1 和 0 来指示 FreqAI 需要删除的位置
        data (NaNs) or felt uncertain about data (i.e. SVM and/or DI index)
        数据 (NaN) 或对数据不确定（即 SVM 和/或 DI 索引）
        """

    # deprecated functions
    # 不推荐使用的函数
    def data_cleaning_train(self, dk: FreqaiDataKitchen, pair: str):
        """
        throw deprecation warning if this function is called
        如果调用此函数，则抛出弃用警告
        """
        logger.warning(
            f"Your model {self.__class__.__name__} relies on the deprecated"
            " data pipeline. Please update your model to use the new data pipeline."
            " This can be achieved by following the migration guide at "
            f"{DOCS_LINK}/strategy_migration/#freqai-new-data-pipeline"
        )
        dk.feature_pipeline = self.define_data_pipeline(threads=dk.thread_count)
        dd = dk.data_dictionary
        (dd["train_features"], dd["train_labels"], dd["train_weights"]) = (
            dk.feature_pipeline.fit_transform(
                dd["train_features"], dd["train_labels"], dd["train_weights"]
            )
        )

        (dd["test_features"], dd["test_labels"], dd["test_weights"]) = (
            dk.feature_pipeline.transform(
                dd["test_features"], dd["test_labels"], dd["test_weights"]
            )
        )

        dk.label_pipeline = self.define_label_pipeline(threads=dk.thread_count)

        dd["train_labels"], _, _ = dk.label_pipeline.fit_transform(dd["train_labels"])
        dd["test_labels"], _, _ = dk.label_pipeline.transform(dd["test_labels"])
        return

    def data_cleaning_predict(self, dk: FreqaiDataKitchen, pair: str):
        """
        throw deprecation warning if this function is called
        如果调用此函数，则抛出弃用警告
        """
        logger.warning(
            f"Your model {self.__class__.__name__} relies on the deprecated"
            " data pipeline. Please update your model to use the new data pipeline."
            " This can be achieved by following the migration guide at "
            f"{DOCS_LINK}/strategy_migration/#freqai-new-data-pipeline"
        )
        dd = dk.data_dictionary
        dd["predict_features"], outliers, _ = dk.feature_pipeline.transform(
            dd["predict_features"], outlier_check=True
        )
        if self.freqai_info.get("DI_threshold", 0) > 0:
            dk.DI_values = dk.feature_pipeline["di"].di_values
        else:
            dk.DI_values = np.zeros(outliers.shape[0])
        dk.do_predict = outliers
        return
