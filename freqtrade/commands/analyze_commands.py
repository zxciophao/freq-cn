import logging
from typing import Any

from freqtrade.enums import RunMode


logger = logging.getLogger(__name__)


def start_analysis_entries_exits(args: dict[str, Any]) -> None:
    """
    Start analysis script
    中文：启动分析脚本
    :param args: Cli args from Arguments()
    中文：args：来自 Arguments() 的 Cli args
    :return: None
    中文：返回：没有任何
    """
    from freqtrade.configuration import setup_utils_configuration
    from freqtrade.data.entryexitanalysis import process_entry_exit_reasons

    # Initialize configuration
    # 初始化配置
    config = setup_utils_configuration(args, RunMode.UTIL_NO_EXCHANGE)

    logger.info("Starting freqtrade in analysis mode")

    process_entry_exit_reasons(config)
