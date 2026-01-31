"""
Module to handle data operations for freqtrade
中文：处理 freqtrade 数据操作的模块
"""

from freqtrade.data import converter


# limit what's imported when using `from freqtrade.data import *`
# 限制使用“from freqtrade.data import *”时导入的内容
__all__ = ["converter"]
