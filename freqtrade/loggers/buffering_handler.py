from logging.handlers import BufferingHandler


class FTBufferingHandler(BufferingHandler):
    def flush(self):
        """
        Override Flush behaviour - we keep half of the configured capacity
        中文：覆盖刷新行为 - 我们保留一半的配置容量
        otherwise, we have moments with "empty" logs.
        中文：否则，我们会遇到“空”日志的时刻。
        """
        self.acquire()
        try:
            # Keep half of the records in buffer.
            # 将一半记录保留在缓冲区中。
            records_to_keep = -int(self.capacity / 2)
            self.buffer = self.buffer[records_to_keep:]
        finally:
            self.release()
