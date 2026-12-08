"""单条引文的受控暂存缓冲与落盘。

约束：单条引文在用户态内存中最多暂存 ``max_buffer_bytes`` 个 UTF-8 字节。
解码后的字符先进入小缓冲，缓冲字节数到达上限即整包 flush 到无缓冲文件，
因此稳态内存占用不超过上限；写盘字节按 flush 的原始字节精确累计。
"""
from __future__ import annotations

import os
from pathlib import Path


class QuoteBufferOverflow(Exception):
    """单条引文的内存暂存超过约定上限（flush 前仍超限）。"""


class QuoteSink:
    def __init__(self, path: Path, max_buffer_bytes: int) -> None:
        if max_buffer_bytes < 4:
            raise ValueError("max_buffer_bytes must be >= 4")
        self._max = max_buffer_bytes
        # 无缓冲原始 IO：写入字节数即实际写盘字节数，不经二次拷贝
        self._fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        self._buf = ""
        self._buf_bytes = 0
        self.bytes_written = 0
        self.closed = False

    def emit(self, ch: str) -> None:
        """接收一个已解码的 Unicode 字符。"""
        ch_bytes = len(ch.encode("utf-8"))
        # 单个字符（最多 4 字节）跨在边界上时，先把此前的完整内容刷盘，
        # 该字符留到下一轮，保证任何一次写盘都不超过上限。
        if self._buf_bytes + ch_bytes > self._max and self._buf:
            self.flush()
        self._buf += ch
        self._buf_bytes += ch_bytes
        if self._buf_bytes >= self._max:
            self.flush()

    def emit_many(self, text: str) -> None:
        for ch in text:
            self.emit(ch)

    def flush(self) -> None:
        if not self._buf:
            return
        payload = self._buf.encode("utf-8")
        # 稳态下不会超过上限；仅在 max<4 等非法配置时可能触发
        if len(payload) > self._max:
            raise QuoteBufferOverflow("quote buffer cannot be flushed within limit")
        os.write(self._fd, payload)
        self.bytes_written += len(payload)
        self._buf = ""
        self._buf_bytes = 0

    def close(self) -> int:
        """落盘残余缓冲并关闭，返回累计实际写盘字节数。"""
        if self.closed:
            return self.bytes_written
        self.flush()
        os.close(self._fd)
        self.closed = True
        return self.bytes_written
