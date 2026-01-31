"""
Slim wrapper around ccxt's Precise (string math)
中文：ccxt 的 Precise 的纤薄包装（字符串数学）
To have imports from freqtrade - and support float initializers
中文：从 freqtrade 导入 - 并支持浮点初始值设定项
"""

from ccxt import Precise


class FtPrecise(Precise):
    def __init__(self, number, decimals=None):
        if not isinstance(number, str):
            number = str(number)
        super().__init__(number, decimals)
