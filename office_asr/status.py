# 终端状态行：实时显示电平、是否在录音、当前片段时长、已归档段数。
#
# 只在 stdout 是终端时才画（重定向到文件或挂在 systemd 下时自动关闭），
# 写日志前先清掉状态行、写完再画回去，避免互相覆盖。
import logging
import sys
import unicodedata


def display_width(s):
    """终端里占的列数：中日韩字符算两列。"""
    return sum(2 if unicodedata.east_asian_width(c) in ("W", "F") else 1 for c in s)


class StatusLine:
    def __init__(self, stream=None):
        self.stream = stream or sys.stdout
        self.enabled = bool(getattr(self.stream, "isatty", lambda: False)())
        self.text = ""
        self._last_width = 0

    def update(self, text):
        self.text = text
        if self.enabled:
            self.render()

    def render(self):
        if not self.enabled or not self.text:
            return
        w = display_width(self.text)
        pad = " " * max(0, self._last_width - w)
        self.stream.write("\r" + self.text + pad)
        self.stream.flush()
        self._last_width = w

    def clear(self):
        if not self.enabled or self._last_width == 0:
            return
        self.stream.write("\r" + " " * self._last_width + "\r")
        self.stream.flush()
        self._last_width = 0

    def disable(self):
        """清掉并彻底停用：日志处理器持有本对象的引用，
        只把调用方的引用置空是拦不住它继续重画的。"""
        self.clear()
        self.enabled = False
        self.text = ""


class StatusAwareHandler(logging.StreamHandler):
    """写日志前清掉状态行，写完再画回去。"""

    def __init__(self, stream=None, status=None):
        super().__init__(stream)
        self.status = status

    def emit(self, record):
        if self.status:
            self.status.clear()
        super().emit(record)
        if self.status:
            self.status.render()
