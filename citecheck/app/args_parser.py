"""增量解析 tool_call 的 JSON arguments 片段。

约定 arguments 是平铺对象，仅含两个字符串键 ``sid`` 与 ``quote``，
键到达顺序不限。解析器逐片段（bytes）喂入，``\\uXXXX`` 转义与多字节
UTF-8 字符都允许跨片段切断。解码出的 quote 字符通过 :class:`QuoteSink`
落盘，sid 为短字符串，收集在内存。
"""
from __future__ import annotations

import codecs
from typing import Callable, Optional

from .quote_sink import QuoteBufferOverflow, QuoteSink


class ArgumentsError(ValueError):
    """arguments 不是约定形状的合法 JSON。"""


_HEX = frozenset(b"0123456789abcdefABCDEF")
_ESCAPES = {
    ord('"'): '"',
    ord("\\"): "\\",
    ord("/"): "/",
    ord("b"): "\b",
    ord("f"): "\f",
    ord("n"): "\n",
    ord("r"): "\r",
    ord("t"): "\t",
}
_WS = frozenset((0x20, 0x09, 0x0A, 0x0D))


class _StringDecoder:
    """增量 JSON 字符串解码器（调用者已消费开引号）。

    输出通过 emit 逐字符回调；返回该片段中闭引号之后的剩余字节；
    未遇闭引号则返回空 bytes，等待下一片段。普通 UTF-8 字节交给
    增量解码器拼接，因此多字节字符可跨片段。
    """

    def __init__(self, emit: Callable[[str], None]) -> None:
        self._emit = emit
        self._utf8 = codecs.getincrementaldecoder("utf-8")()
        self.state = "normal"          # normal/escape/uXXXX/surrogate*/surrogate_u
        self._hex = ""
        self._high = 0
        self.closed = False           # 是否已遇闭引号

    def feed(self, chunk: bytes) -> bytes:
        i = 0
        n = len(chunk)
        while i < n:
            b = chunk[i]
            state = self.state
            if state == "normal":
                if b == 0x5C:
                    self.state = "escape"
                elif b == 0x22:
                    self.closed = True
                    return chunk[i + 1 :]
                elif b < 0x20:
                    raise ArgumentsError("unescaped control character in string")
                else:
                    ch = self._utf8.decode(bytes((b,)))
                    if ch:
                        self._emit(ch)
            elif state == "escape":
                if b in _ESCAPES:
                    self._emit(_ESCAPES[b])
                    self.state = "normal"
                elif b == 0x75:  # u
                    self.state = "uXXXX"
                    self._hex = ""
                else:
                    raise ArgumentsError(f"bad escape \\{chr(b)!r}")
            elif state == "uXXXX":
                if b not in _HEX:
                    raise ArgumentsError("bad \\u escape")
                self._hex += chr(b)
                if len(self._hex) == 4:
                    self._consume_codepoint(int(self._hex, 16))
            elif state == "surrogate":
                if b != 0x5C:
                    raise ArgumentsError("expected backslash after high surrogate")
                self.state = "surrogate_bs"
            elif state == "surrogate_bs":
                if b != 0x75:
                    raise ArgumentsError("expected \\u after high surrogate")
                self.state = "surrogate_u"
                self._hex = ""
            elif state == "surrogate_u":
                if b not in _HEX:
                    raise ArgumentsError("bad surrogate \\u escape")
                self._hex += chr(b)
                if len(self._hex) == 4:
                    low = int(self._hex, 16)
                    if not 0xDC00 <= low <= 0xDFFF:
                        raise ArgumentsError("low surrogate expected")
                    cp = 0x10000 + ((self._high - 0xD800) << 10) + (low - 0xDC00)
                    self._emit(chr(cp))
                    self.state = "normal"
            i += 1
        return b""

    def _consume_codepoint(self, cp: int) -> None:
        if 0xD800 <= cp <= 0xDBFF:
            self._high = cp
            self.state = "surrogate"
        elif 0xDC00 <= cp <= 0xDFFF:
            raise ArgumentsError("lone low surrogate")
        else:
            self._emit(chr(cp))
            self.state = "normal"

    def finish(self) -> None:
        if self.state != "normal":
            raise ArgumentsError("unterminated string escape at end of arguments")
        if self._utf8.decode(b"", final=True):
            raise ArgumentsError("truncated UTF-8 sequence in string")


# 状态：
#   start        期待 '{'
#   want_key     期待键（'\"'）或（空对象时）'}'
#   key          正在解析键字符串
#   after_key    键已闭合，期待 ':'
#   want_value   期待值的开引号
#   value        正在解析值字符串
#   want_comma   期待 ',' 或 '}'
#   end          已遇 '}'
#   dead         本片段已失败，后续一律忽略
class IncrementalArgumentsParser:
    def __init__(self, sink_factory: Callable[[], QuoteSink]) -> None:
        self._sink_factory = sink_factory
        self._state = "start"
        self._decoder: Optional[_StringDecoder] = None
        self._key = ""
        self._sid_parts: list[str] = []
        self.sid: Optional[str] = None
        self.quote_sink: Optional[QuoteSink] = None
        self._seen: set[str] = set()

    # ---- 对外接口 ----
    def feed(self, fragment: bytes) -> None:
        if self._state == "dead":
            return
        try:
            self._feed(fragment)
        except (ArgumentsError, QuoteBufferOverflow):
            self._state = "dead"
            raise

    def finish(self) -> None:
        if self._state == "dead":
            raise ArgumentsError("arguments already failed")
        if self._state != "end":
            raise ArgumentsError("incomplete arguments JSON")
        if "sid" not in self._seen or "quote" not in self._seen:
            raise ArgumentsError("arguments must contain both sid and quote")

    # ---- 内部实现 ----
    def _feed(self, fragment: bytes) -> None:
        data = fragment
        while data:
            st = self._state
            if st == "key":
                assert self._decoder is not None
                remainder = self._decoder.feed(data)
                if not self._decoder.closed:
                    return  # 键字符串尚未闭合
                self._decoder = None
                self._state = "after_key"
                data = remainder
                continue
            if st == "value":
                assert self._decoder is not None
                remainder = self._decoder.feed(data)
                if not self._decoder.closed:
                    return  # 值字符串尚未闭合，等待下一片段
                self._close_value()
                self._decoder = None
                data = remainder
                continue

            b = data[0]
            if b in _WS:
                data = data[1:]
                continue
            if st == "start":
                if b != 0x7B:
                    raise ArgumentsError("arguments must be a JSON object")
                self._state = "want_key"
            elif st == "want_key":
                if b == 0x7D and not self._seen:
                    raise ArgumentsError("empty arguments object")
                if b != 0x22:
                    raise ArgumentsError("expected string key")
                self._key = ""
                self._decoder = _StringDecoder(self._on_key_char)
                self._state = "key"
            elif st == "after_key":
                if b != 0x3A:
                    raise ArgumentsError("expected ':' after key")
                self._state = "want_value"
            elif st == "want_value":
                if b != 0x22:
                    raise ArgumentsError("only string values are supported")
                self._begin_value()
            elif st == "want_comma":
                if b == 0x7D:
                    self._state = "end"
                elif b == 0x2C:
                    self._state = "want_key"
                else:
                    raise ArgumentsError("expected ',' or '}'")
            else:
                raise ArgumentsError(f"unexpected byte in state {st}")
            data = data[1:]

    def _on_key_char(self, ch: str) -> None:
        self._key += ch

    def _begin_value(self) -> None:
        key = self._key
        if key not in ("sid", "quote"):
            raise ArgumentsError(f"unknown key {key!r}")
        if key in self._seen:
            raise ArgumentsError(f"duplicate key {key!r}")
        self._seen.add(key)
        if key == "sid":
            self._decoder = _StringDecoder(self._sid_parts.append)
        else:
            sink = self._sink_factory()
            self.quote_sink = sink
            self._decoder = _StringDecoder(sink.emit)
        self._state = "value"

    def _close_value(self) -> None:
        if self._key == "sid":
            sid = "".join(self._sid_parts)
            if not sid:
                raise ArgumentsError("sid must be a non-empty string")
            self.sid = sid
        self._state = "want_comma"
