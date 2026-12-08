"""构造 SSE 事件流的辅助函数。"""
from __future__ import annotations

import json


def sse_event(obj: dict) -> bytes:
    return b"data: " + json.dumps(obj, ensure_ascii=False).encode("utf-8") + b"\n\n"


def tool_fragment(idx: int, fragment: str) -> bytes:
    return sse_event(
        {
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": idx,
                                "function": {"name": "cite", "arguments": fragment},
                            }
                        ]
                    },
                }
            ]
        }
    )


def finish_event(reason: str = "tool_calls") -> bytes:
    return sse_event(
        {"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]}
    )


DONE = b"data: [DONE]\n\n"


def post_split(client, body: bytes, chunk: int = 1):
    """以指定字节块大小流式发送请求体，模拟任意字节边界到达。

    TestClient/ASGI 会剥离 HTTP chunked 分帧，应用 request.stream()
    拿到的是重组后的原始字节，因此这里同时验证了端到端的分块喂入。
    """
    gen = (body[i : i + chunk] for i in range(0, len(body), chunk))
    return client.post(
        "/verify",
        content=gen,
        headers={"content-type": "text/event-stream"},
    )
