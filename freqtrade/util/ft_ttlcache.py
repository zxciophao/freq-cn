import time

from cachetools import TTLCache


class FtTTLCache(TTLCache):
    """
    A TTLCache with a different default timer to allow for easier mocking in tests.
    中文：具有不同默认计时器的 TTLCache，以便在测试中更轻松地进行模拟。
    """

    def __init__(self, maxsize, ttl, timer=time.time, getsizeof=None):
        super().__init__(maxsize=maxsize, ttl=ttl, timer=timer, getsizeof=getsizeof)
