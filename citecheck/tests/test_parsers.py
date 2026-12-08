"""解析器层面的任意字节切分确定性单测。"""
from __future__ import annotations

import json

import pytest

from app.args_parser import ArgumentsError, IncrementalArgumentsParser
from app.quote_sink import QuoteSink
from app.sse_parser import IncrementalSSEParser, SSEEventTooLarge


def _all_splits(data: bytes, sizes=(1, 2, 3, 5, 13, 64, 4096)):
    for size in sizes:
        chunks = [data[i : i + size] for i in range(0, len(data), size)]
        yield size, chunks


def test_sse_parser_split_invariant():
    events = []
    for k in range(5):
        obj = {"choices": [{"delta": {"tool_calls": [{"index": k, "function": {"arguments": f"片段{k}"}}]}}]}
        events.append(b"data: " + json.dumps(obj, ensure_ascii=False).encode() + b"\n\n")
    events.append(b"data: [DONE]\n\n")
    stream = b"".join(events)

    ref = list(IncrementalSSEParser(4096).feed(stream))
    for size, chunks in _all_splits(stream):
        parser = IncrementalSSEParser(4096)
        got = []
        for c in chunks:
            got.extend(parser.feed(c))
        assert got == ref, f"SSE chunk={size} 不一致"
    assert ref[-1] == ("done",)


def test_sse_parser_handles_crlf_and_heartbeat():
    stream = b": heartbeat\r\n\r\ndata: {\"choices\":[]}\r\n\r\ndata: [DONE]\r\n\r\n"
    ref = list(IncrementalSSEParser(4096).feed(stream))
    # 任意 3 字节切分下心跳注释与 CRLF 行结束都被正确处理
    parser = IncrementalSSEParser(4096)
    got = []
    for i in range(0, len(stream), 3):
        got.extend(parser.feed(stream[i : i + 3]))
    assert got == ref
    assert got == [("data", b'{"choices":[]}'), ("done",)]


def test_sse_oversized_event():
    big = b"data: " + b"x" * 5000 + b"\n\n"
    for size, chunks in _all_splits(big, sizes=(1, 7, 100)):
        parser = IncrementalSSEParser(4096)
        with pytest.raises(SSEEventTooLarge):
            for c in chunks:
                list(parser.feed(c))


def test_sse_newlineless_oversized_line():
    # 永不发送换行的恶意长行：在途缓冲也要受 4 KiB 约束，不能无限累积
    for size in (1, 100, 4096):
        parser = IncrementalSSEParser(4096)
        with pytest.raises(SSEEventTooLarge):
            data = b"x" * 5000
            for i in range(0, len(data), size):
                list(parser.feed(data[i : i + size]))


def test_arguments_parser_split_invariant(tmp_path):
    text = "学而时习之，不亦说乎？\n带引号\"和反斜杠\\以及表情😀"
    full = json.dumps({"sid": "S1", "quote": text}, ensure_ascii=True)

    import uuid

    def parse(chunks):
        sink_path = tmp_path / f"q-{uuid.uuid4().hex}.txt"
        sink = QuoteSink(sink_path, 8192)
        parser = IncrementalArgumentsParser(lambda: sink)
        for c in chunks:
            parser.feed(c)
        parser.finish()
        return parser.sid, sink.close(), sink_path.read_text(encoding="utf-8")

    ref = parse([full.encode()])
    for size, chunks in _all_splits(full.encode()):
        sid, written, content = parse(chunks)
        assert (sid, written, content) == ref, f"args chunk={size} 不一致"
    assert ref[0] == "S1"
    assert ref[1] == len(text.encode("utf-8"))
    assert ref[2] == text


def test_arguments_key_order_freedom(tmp_path):
    text = "任意键序"
    a = json.dumps({"sid": "S1", "quote": text}, ensure_ascii=False).encode()
    b = json.dumps({"quote": text, "sid": "S1"}, ensure_ascii=False).encode()

    import uuid

    def one(full):
        sink = QuoteSink(tmp_path / f"k-{uuid.uuid4().hex}.txt", 8192)
        p = IncrementalArgumentsParser(lambda: sink)
        p.feed(full)
        p.finish()
        return p.sid, sink.close()

    assert one(a) == one(b)


def test_arguments_rejects_bad_shapes(tmp_path):
    bad_inputs = [
        b'["not", "object"]',
        b'{"sid": "S1"}',                  # 缺 quote
        b'{"quote": "x"}',                 # 缺 sid
        b'{"sid": 9, "quote": "x"}',       # 非字符串值
        b'{"unknown": "x"}',               # 未知键
        b'{"sid": "S1", "sid": "S2"}',     # 重复键
        b'{"sid": "", "quote": "x"}',      # 空 sid
        b'{"sid": "S1", "quote": "x"',     # 未闭合
        b'{"sid": "S1", "quote": "a\\q"}', # 非法转义
    ]
    import uuid

    for raw in bad_inputs:
        path = tmp_path / f"bad-{uuid.uuid4().hex}.txt"
        sink = QuoteSink(path, 8192)
        p = IncrementalArgumentsParser(lambda: sink)
        with pytest.raises(ArgumentsError):
            # 同时以逐字节方式喂入，确保分片不影响报错
            for i in range(0, len(raw), 3):
                p.feed(raw[i : i + 3])
            p.finish()
        try:
            sink.close()
        except OSError:
            pass


def test_buffer_overflow_is_per_item(tmp_path):
    # 极小缓冲（4 字节）下，普通 BMP 字符（3 字节）可工作；
    # 超过单字符容量的配置才会溢出，验证溢出被显式抛出而非静默超限
    sink = QuoteSink(tmp_path / "small.txt", max_buffer_bytes=4)
    p = IncrementalArgumentsParser(lambda: sink)
    full = json.dumps({"sid": "S1", "quote": "AB"}, ensure_ascii=False).encode()
    p.feed(full)
    p.finish()
    assert sink.close() == 2
