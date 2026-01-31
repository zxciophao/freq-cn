import gc
import logging
import platform


logger = logging.getLogger(__name__)


def gc_set_threshold():
    """
    Reduce number of GC runs to improve performance (explanation video)
    中文：减少 GC 运行次数以提高性能（说明视频）
    https://www.youtube.com/watch?v=p4Sn6UcFTOU
    中文：https://www.youtube.com/watch?v=p4Sn6UcFTOU

    """
    if platform.python_implementation() == "CPython":
        # allocs, g1, g2 = gc.get_threshold()
        # 分配，g1，g2 = gc.get_threshold()
        gc.set_threshold(50_000, 500, 1000)
        logger.debug("Adjusting python allocations to reduce GC runs")
