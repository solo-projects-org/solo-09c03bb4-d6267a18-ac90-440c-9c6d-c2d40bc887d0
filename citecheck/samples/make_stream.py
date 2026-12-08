#!/usr/bin/env python3
"""生成 OpenAI Chat Completions 单 choice SSE 样例流。

用法：
  python3 make_stream.py interleave    两条 cite 调用按 index 交错
  python3 make_stream.py big-first     超过 8 KiB 的引文先于 sid 到达
  python3 make_stream.py escape-split  转义序列被切在两个事件之间
  python3 make_stream.py truncate      流截断（无 finish_reason、无 [DONE]）

输出原始 SSE 字节到 stdout，可直接管道给 /verify。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

TEXTBOOK_DIR = Path(__file__).resolve().parents[1] / "data" / "textbook"


def _segment(sid: str) -> str:
    return (TEXTBOOK_DIR / f"{sid}.txt").read_text(encoding="utf-8")


def event(obj: dict) -> bytes:
    return b"data: " + json.dumps(obj, ensure_ascii=False).encode("utf-8") + b"\n\n"


def tool_delta(idx: int, fragment: str) -> bytes:
    return event(
        {
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": idx,
                                "id": f"call_{idx}" if fragment.startswith("{") else None,
                                "type": "function",
                                "function": {
                                    "name": "cite" if fragment.startswith("{") else None,
                                    "arguments": fragment,
                                },
                            }
                        ]
                    },
                }
            ]
        }
    )


def finish(reason: str = "tool_calls") -> bytes:
    return event({"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]})


DONE = b"data: [DONE]\n\n"


def stream_interleave() -> bytes:
    # 两条调用交错：index 0 与 index 1 的 arguments 片段交替到达，
    # 各自引用完整段落，键序不同（一个 sid 在前，一个 quote 在前）
    full0 = json.dumps({"sid": "S1", "quote": _segment("S1")}, ensure_ascii=False)
    full1 = json.dumps({"quote": _segment("S2"), "sid": "S2"}, ensure_ascii=False)
    cut0, cut1 = 17, 13
    out = event({"choices": [{"index": 0, "delta": {"role": "assistant"}}]})
    out += tool_delta(0, full0[:cut0])
    out += tool_delta(1, full1[:cut1])
    out += tool_delta(0, full0[cut0:])
    out += tool_delta(1, full1[cut1:])
    out += finish() + DONE
    return out


def stream_big_first() -> bytes:
    # quote 键先到，且引文 >8 KiB，sid 在最后才到达；
    # arguments 增量分散在多个 <4 KiB 的事件中，边接收边落盘。
    # 切分点只落在 quote 字符串内部，保证每个片段本身是合法的增量前缀。
    long_text = _segment("S2") * 400  # 以 S2 全文为前缀，约 24 KiB
    prefix = '{"quote": '
    suffix = ', "sid": "S2"}'
    quoted = json.dumps(long_text, ensure_ascii=False)
    step = 1024
    out = tool_delta(0, prefix)
    for i in range(0, len(quoted), step):
        out += tool_delta(0, quoted[i : i + step])
    out += tool_delta(0, suffix)
    out += finish() + DONE
    return out


def stream_escape_split() -> bytes:
    # JSON 转义 \" 与 \n 被切在两个 SSE 事件中间；教材 S1 含真实换行
    text = '学而时习之，不亦说乎？有朋自远方来，不亦乐乎？人不知而不愠，不亦君子乎？\n'
    full = '{"sid": "S1", "quote": ' + json.dumps(text, ensure_ascii=False) + "}"
    cut = full.index("\\n") + 1  # 切在反斜杠与 n 之间
    out = tool_delta(0, full[:cut])
    out += tool_delta(0, full[cut:])
    out += finish() + DONE
    return out


def stream_truncate() -> bytes:
    # 只有部分参数片段，没有 finish_reason 也没有 [DONE]
    return tool_delta(0, '{"sid": "S1", "quote": "学而时习之')


def main() -> int:
    if len(sys.argv) != 2 or sys.argv[1] not in (
        "interleave",
        "big-first",
        "escape-split",
        "truncate",
    ):
        print(__doc__)
        return 2
    table = {
        "interleave": stream_interleave,
        "big-first": stream_big_first,
        "escape-split": stream_escape_split,
        "truncate": stream_truncate,
    }
    sys.stdout.buffer.write(table[sys.argv[1]]())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
