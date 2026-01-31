# ensure users can still use a non-torch freqai version
# 确保用户仍然可以使用非 Torch freqai 版本
try:
    from freqtrade.freqai.tensorboard.tensorboard import TensorBoardCallback, TensorboardLogger

    TBLogger = TensorboardLogger
    TBCallback = TensorBoardCallback
except ModuleNotFoundError:
    from freqtrade.freqai.tensorboard.base_tensorboard import (
        BaseTensorBoardCallback,
        BaseTensorboardLogger,
    )

    TBLogger = BaseTensorboardLogger  # type: ignore
    # 类型：忽略
    TBCallback = BaseTensorBoardCallback  # type: ignore
    # 类型：忽略

__all__ = ("TBLogger", "TBCallback")
