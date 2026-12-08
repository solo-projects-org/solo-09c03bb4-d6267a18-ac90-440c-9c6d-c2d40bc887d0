#!/usr/bin/env python3
"""把样例 SSE 流发给 /verify，可选任意字节切分尺寸验证解析确定性。

用法：
  python3 client.py interleave                 默认按 1 字节切分发送
  python3 client.py big-first --chunk 512
  python3 client.py truncate --url http://localhost:8000
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import httpx

sys.path.insert(0, os.path.dirname(__file__))
from make_stream import (  # noqa: E402
    stream_big_first,
    stream_escape_split,
    stream_interleave,
    stream_truncate,
)

STREAMS = {
    "interleave": stream_interleave,
    "big-first": stream_big_first,
    "escape-split": stream_escape_split,
    "truncate": stream_truncate,
}


def split_bytes(data: bytes, size: int):
    for i in range(0, len(data), size):
        yield data[i : i + size]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=list(STREAMS))
    ap.add_argument("--url", default="http://localhost:8000/verify")
    ap.add_argument("--chunk", type=int, default=1, help="每次发送的字节数")
    args = ap.parse_args()

    body = STREAMS[args.scenario]()
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            args.url,
            content=split_bytes(body, args.chunk),
            headers={"content-type": "text/event-stream"},
        )
    print(f"HTTP {resp.status_code}")
    print(json.dumps(resp.json(), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
