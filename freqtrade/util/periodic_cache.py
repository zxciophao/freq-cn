from datetime import UTC, datetime

from cachetools import TTLCache


class PeriodicCache(TTLCache):
    """
    Special cache that expires at "straight" times
    中文：在“直接”时间过期的特殊缓存
    A timer with ttl of 3600 (1h) will expire at every full hour (:00).
    中文：ttl 为 3600 (1h) 的计时器将在每个整小时 (:00) 到期。
    """

    def __init__(self, maxsize, ttl, getsizeof=None):
        def local_timer():
            ts = datetime.now(UTC).timestamp()
            offset = ts % ttl
            return ts - offset

        # Init with smlight offset
        # 带有轻微偏移的初始化
        super().__init__(maxsize=maxsize, ttl=ttl - 1e-5, timer=local_timer, getsizeof=getsizeof)
