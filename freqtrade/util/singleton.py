from typing import Any


class SingletonMeta(type):
    """
    A thread-safe implementation of Singleton.
    中文：Singleton 的线程安全实现。
    Use as metaclass to create singleton classes.
    中文：用作元类来创建单例类。
    """

    _instances: dict = {}

    def __call__(cls, *args: Any, **kwargs: Any) -> Any:
        if cls not in cls._instances:
            instance = super().__call__(*args, **kwargs)
            cls._instances[cls] = instance
        return cls._instances[cls]
