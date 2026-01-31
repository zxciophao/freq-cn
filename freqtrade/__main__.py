#!/usr/bin/env python3
# !/usr/bin/env python3
"""
__main__.py for Freqtrade
中文：Freqtrade 的 __main__.py
To launch Freqtrade as a module
中文：将 Freqtrade 作为模块启动

> python -m freqtrade (with Python >= 3.11)
中文：> python -m freqtrade （Python >= 3.11）
"""

from freqtrade import main


if __name__ == "__main__":
    main.main()
