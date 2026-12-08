"""增量 SSE 解析器。

按任意字节边界反复 :meth:`feed` 都能得到与一次性喂入完全相同的事件序列：
解析器自身持有跨行、跨事件的残余缓冲。

事件大小按该事件的原始字节累计（字段行 + 行结束符 + 收尾空行），
超过 ``max_event_bytes`` 立即抛出 :class:`SSEEventTooLarge`。
"""
from __future__ import annotations

from typing import Iterator


class SSEEventTooLarge(Exception):
    """单个 SSE 事件超过约定的最大字节数。"""


# 事件元素：("data", 载荷 bytes) 或 ("done",)
SSEEvent = tuple


class IncrementalSSEParser:
    def __init__(self, max_event_bytes: int) -> None:
        self._max_event_bytes = max_event_bytes
        self._buf = b""
        self._data_lines: list[bytes] = []
        self._event_size = 0

    def feed(self, data: bytes) -> Iterator[SSEEvent]:
        self._buf += data
        while True:
            nl = self._buf.find(b"\n")
            if nl < 0:
                # 此时 _buf 只含当前事件尚未遇到换行的部分行；
                # 连同已累计的完整行一起核算，拦截无换行的超长事件。
                if self._event_size + len(self._buf) > self._max_event_bytes:
                    raise SSEEventTooLarge(
                        f"SSE event exceeds {self._max_event_bytes} bytes"
                    )
                break
            raw_line = self._buf[:nl]
            self._buf = self._buf[nl + 1 :]
            if raw_line.endswith(b"\r"):
                raw_line = raw_line[:-1]
            # 行字节 + 被消费的换行符（CRLF 时 CR 已含在行内）
            self._event_size += len(raw_line) + 1
            if self._event_size > self._max_event_bytes:
                raise SSEEventTooLarge(
                    f"SSE event exceeds {self._max_event_bytes} bytes"
                )

            if raw_line == b"":
                # 空行：派发当前事件
                if self._data_lines:
                    payload = b"\n".join(self._data_lines)
                    self._data_lines = []
                    # 收尾空行的 1 字节已计入 event_size
                    self._event_size = 0
                    if payload == b"[DONE]":
                        yield ("done",)
                    else:
                        yield ("data", payload)
                else:
                    # 注释/心跳构成的空事件，直接复位
                    self._event_size = 0
                continue

            if raw_line.startswith(b":"):
                continue  # SSE 注释/心跳
            if raw_line == b"data":
                value = b""
            elif raw_line.startswith(b"data:"):
                value = raw_line[5:]
                if value.startswith(b" "):
                    value = value[1:]
            else:
                # event:/id:/retry: 等字段对本场景无意义，字节仍计入事件大小
                continue
            self._data_lines.append(value)
