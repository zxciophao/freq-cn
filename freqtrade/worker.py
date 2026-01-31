"""
Main Freqtrade worker class.
中文：主要 Freqtrade 工人阶级。
"""

import logging
import time
import traceback
from collections.abc import Callable
from os import getpid
from typing import Any

import sdnotify

from freqtrade import __version__
from freqtrade.configuration import Configuration
from freqtrade.constants import PROCESS_THROTTLE_SECS, RETRY_TIMEOUT, Config
from freqtrade.enums import RPCMessageType, State
from freqtrade.exceptions import OperationalException, TemporaryError
from freqtrade.exchange import timeframe_to_next_date
from freqtrade.freqtradebot import FreqtradeBot


logger = logging.getLogger(__name__)


class Worker:
    """
    Freqtradebot worker class
    中文：Freqtradebot工人阶级
    """

    def __init__(self, args: dict[str, Any], config: Config | None = None) -> None:
        """
        Init all variables and objects the bot needs to work
        中文：初始化机器人工作所需的所有变量和对象
        """
        logger.info(f"Starting worker {__version__}")

        self._args = args
        self._config = config
        self._init(False)

        self._heartbeat_msg: float = 0

        # Tell systemd that we completed initialization phase
        # 告诉 systemd 我们完成了初始化阶段
        self._notify("READY=1")

    def _init(self, reconfig: bool) -> None:
        """
        Also called from the _reconfigure() method (with reconfig=True).
        中文：也从 _reconfigure() 方法调用（reconfig=True）。
        """
        if reconfig or self._config is None:
            # Load configuration
            # 负载配置
            self._config = Configuration(self._args, None).get_config()

        # Init the instance of the bot
        # 初始化机器人实例
        self.freqtrade = FreqtradeBot(self._config)

        internals_config = self._config.get("internals", {})
        self._throttle_secs = internals_config.get("process_throttle_secs", PROCESS_THROTTLE_SECS)
        self._heartbeat_interval = internals_config.get("heartbeat_interval", 60)

        self._sd_notify = (
            sdnotify.SystemdNotifier()
            if self._config.get("internals", {}).get("sd_notify", False)
            else None
        )

    def _notify(self, message: str) -> None:
        """
        Removes the need to verify in all occurrences if sd_notify is enabled
        中文：无需在所有情况下验证 sd_notify 是否已启用
        :param message: Message to send to systemd if it's enabled.
        中文：message：如果启用了 systemd，则发送消息。
        """
        if self._sd_notify:
            logger.debug(f"sd_notify: {message}")
            self._sd_notify.notify(message)

    @staticmethod
    def _state_label(state: State) -> str:
        labels = {
            State.RUNNING: "运行中",
            State.PAUSED: "已暂停",
            State.STOPPED: "已停止",
            State.RELOAD_CONFIG: "重载配置中",
        }
        return labels.get(state, str(state))

    def run(self) -> None:
        state = None
        while True:
            state = self._worker(old_state=state)
            if state == State.RELOAD_CONFIG:
                self._reconfigure()

    def _worker(self, old_state: State | None) -> State:
        """
        The main routine that runs each throttling iteration and handles the states.
        中文：运行每个节流迭代并处理状态的主例程。
        :param old_state: the previous service state from the previous call
        中文：old_state：上次调用的先前服务状态
        :return: current service state
        中文：返回：当前服务状态
        """
        state = self.freqtrade.state

        # Log state transition
        # 记录状态转换
        if state != old_state:
            if old_state != State.RELOAD_CONFIG:
                self.freqtrade.notify_status(self._state_label(state))

            logger.info(
                f"Changing state{f' from {old_state.name}' if old_state else ''} to: {state.name}"
            )
            if state in (State.RUNNING, State.PAUSED) and old_state not in (
                State.RUNNING,
                State.PAUSED,
            ):
                self.freqtrade.startup()

            if state == State.STOPPED:
                self.freqtrade.check_for_open_trades()

            # Reset heartbeat timestamp to log the heartbeat message at
            # 重置心跳时间戳以记录心跳消息
            # first throttling iteration when the state changes
            # 状态改变时的第一次节流迭代
            self._heartbeat_msg = 0

        if state == State.STOPPED:
            # Ping systemd watchdog before sleeping in the stopped state
            # 在停止状态下休眠之前 Ping systemd 看门狗
            self._notify("WATCHDOG=1\nSTATUS=State: STOPPED.")

            self._throttle(func=self._process_stopped, throttle_secs=self._throttle_secs)

        elif state in (State.RUNNING, State.PAUSED):
            state_str = "RUNNING" if state == State.RUNNING else "PAUSED"
            # Ping systemd watchdog before throttling
            # 在限制之前 Ping systemd 看门狗
            self._notify(f"WATCHDOG=1\nSTATUS=State: {state_str}.")

            # Use an offset of 1s to ensure a new candle has been issued
            # 使用 1 秒的偏移量来确保已发出新蜡烛
            self._throttle(
                func=self._process_running,
                throttle_secs=self._throttle_secs,
                timeframe=self._config["timeframe"] if self._config else None,
                timeframe_offset=1,
            )

        if self._heartbeat_interval:
            now = time.time()
            if (now - self._heartbeat_msg) > self._heartbeat_interval:
                version = __version__
                strategy_version = self.freqtrade.strategy.version()
                if strategy_version is not None:
                    version += ", strategy_version: " + strategy_version
                logger.info(
                    f"Bot heartbeat. PID={getpid()}, version='{version}', state='{state.name}'"
                )
                self._heartbeat_msg = now

        return state

    def _throttle(
        self,
        func: Callable[..., Any],
        throttle_secs: float,
        timeframe: str | None = None,
        timeframe_offset: float = 1.0,
        *args,
        **kwargs,
    ) -> Any:
        """
        Throttles the given callable that it
        中文：限制给定的可调用对象
        takes at least `min_secs` to finish execution.
        中文：至少需要“min_secs”才能完成执行。
        :param func: Any callable
        中文：func：任何可调用的
        :param throttle_secs: throttling iteration execution time limit in seconds
        中文：throttle_secs：限制迭代执行时间（以秒为单位）
        :param timeframe: ensure iteration is executed at the beginning of the next candle.
        中文：timeframe：确保迭代在下一根蜡烛开始时执行。
        :param timeframe_offset: offset in seconds to apply to the next candle time.
        中文：timeframe_offset：以秒为单位的偏移量应用于下一个蜡烛时间。
        :return: Any (result of execution of func)
        中文：返回：任意（func 执行结果）
        """
        last_throttle_start_time = time.time()
        logger.debug("========================================")
        result = func(*args, **kwargs)
        time_passed = time.time() - last_throttle_start_time
        sleep_duration = throttle_secs - time_passed
        if timeframe:
            next_tf = timeframe_to_next_date(timeframe)
            # Maximum throttling should be until new candle arrives
            # 最大限制应该是直到新蜡烛到达为止
            # Offset is added to ensure a new candle has been issued.
            # 添加偏移量以确保已发出新蜡烛。
            next_tft = next_tf.timestamp() - time.time()
            next_tf_with_offset = next_tft + timeframe_offset
            if next_tft < sleep_duration and sleep_duration < next_tf_with_offset:
                # Avoid hitting a new loop between the new candle and the candle with offset
                # 避免在新蜡烛和有偏移的蜡烛之间形成新的循环
                sleep_duration = next_tf_with_offset
            sleep_duration = min(sleep_duration, next_tf_with_offset)
        sleep_duration = max(sleep_duration, 0.0)
        # next_iter = datetime.now(timezone.utc) + timedelta(seconds=sleep_duration)
        # next_iter = datetime.now(timezone.utc) + timedelta(秒=sleep_duration)

        logger.debug(
            f"Throttling with '{func.__name__}()': sleep for {sleep_duration:.2f} s, "
            f"last iteration took {time_passed:.2f} s."
            #  f"next: {next_iter}"
            # f“下一个：{next_iter}”
        )
        self._sleep(sleep_duration)
        return result

    @staticmethod
    def _sleep(sleep_duration: float) -> None:
        """Local sleep method - to improve testability"""
        time.sleep(sleep_duration)

    def _process_stopped(self) -> None:
        self.freqtrade.process_stopped()

    def _process_running(self) -> None:
        try:
            self.freqtrade.process()
        except TemporaryError as error:
            logger.warning(f"Error: {error}, retrying in {RETRY_TIMEOUT} seconds...")
            time.sleep(RETRY_TIMEOUT)
        except OperationalException:
            tb = traceback.format_exc()
            hint = "若确认安全，请发送 `/start` 重新启动。"

            self.freqtrade.notify_status(
                f"*运行异常:*\n```\n{tb}```\n {hint}", msg_type=RPCMessageType.EXCEPTION
            )

            logger.exception("OperationalException. Stopping trader ...")
            self.freqtrade.state = State.STOPPED

    def _reconfigure(self) -> None:
        """
        Cleans up current freqtradebot instance, reloads the configuration and
        中文：清理当前 freqtradebot 实例，重新加载配置并
        replaces it with the new instance
        中文：将其替换为新实例
        """
        # Tell systemd that we initiated reconfiguration
        # 告诉 systemd 我们启动了重新配置
        self._notify("RELOADING=1")

        # Clean up current freqtrade modules
        # 清理当前的 freqtrade 模块
        self.freqtrade.cleanup()

        # Load and validate config and create new instance of the bot
        # 加载并验证配置并创建机器人的新实例
        self._init(True)

        self.freqtrade.notify_status(
            f"配置已重载，当前状态: {self._state_label(State(self.freqtrade.state))}"
        )

        # Tell systemd that we completed reconfiguration
        # 告诉 systemd 我们完成了重新配置
        self._notify("READY=1")

    def exit(self) -> None:
        # Tell systemd that we are exiting now
        # 告诉 systemd 我们现在要退出
        self._notify("STOPPING=1")

        if self.freqtrade:
            self.freqtrade.notify_status("进程已退出")
            self.freqtrade.cleanup()
