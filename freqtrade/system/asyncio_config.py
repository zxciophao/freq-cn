import sys


def asyncio_setup() -> None:  # pragma: no cover
# 编译指示：无覆盖
    # Set eventloop for win32 setups
    # 为 win32 设置设置事件循环

    if sys.platform == "win32":
        import asyncio

        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
