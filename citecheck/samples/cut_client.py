#!/usr/bin/env python3
"""调用新增的 POST /cut 裁剪共享回归样本，并可选回送 /verify 闭环验证。

典型用法（先 `docker compose up --build` 或本地 uvicorn 起服务）：

  # 1) 同事件有留有删 + 跨事件分片；名单只含 S1
  python3 samples/cut_client.py mixed --sids S1 --roundtrip

  # 2) 超过 8 KiB 的引文先于 sid 到达（名单含 S2），按 64 字节极端切分
  python3 samples/cut_client.py big-first --sids S2 --chunk 64 --roundtrip

  # 3) 流截断录制：服务应返回 JSON 原因（missing_done_marker），不出样本
  python3 samples/cut_client.py truncate --sids S1

  # 4) 名单含两段：mixed 中 index=3/5/9 三条全部入选并重新连续编号
  python3 samples/cut_client.py mixed --sids S1,S2

也可以只看原始导出 SSE，配合 curl：

  python3 samples/make_stream.py cut-mixed | \\
    curl -sS -X POST 'http://localhost:8000/cut?sids=S1' \\
      -H 'content-type: text/event-stream' --data-binary @-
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
    stream_cut_mixed,
    stream_escape_split,
    stream_interleave,
    stream_truncate,
)

STREAMS = {
    "mixed": stream_cut_mixed,
    "cut-mixed": stream_cut_mixed,
    "big-first": stream_big_first,
    "interleave": stream_interleave,
    "escape-split": stream_escape_split,
    "truncate": stream_truncate,
}


def split_bytes(data: bytes, size: int):
    for i in range(0, len(data), size):
        yield data[i : i + size]


def verify_url_for(cut_url: str) -> str:
    if cut_url.rstrip("/").endswith("/cut") or cut_url.rstrip("/").endswith(
        "/extract"
    ):
        return cut_url.rstrip("/")[: -len("/cut")] + "/verify"
    return "http://localhost:8000/verify"


def main() -> int:
    ap = argparse.ArgumentParser(description="调用 /cut 裁剪可共享 SSE 样本")
    ap.add_argument(
        "scenario",
        choices=sorted(STREAMS),
        help="样例流：mixed=同事件有留有删；big-first=>8KiB 引文先于 sid；"
        "truncate=流截断；interleave/escape-split 为既有样例",
    )
    ap.add_argument("--sids", default="S1", help="可共享段号名单，逗号分隔，如 S1,S2")
    ap.add_argument("--url", default="http://localhost:8000/cut", help="/cut 地址")
    ap.add_argument(
        "--chunk", type=int, default=1, help="请求体按多少字节一块发送（默认 1，极端切分）"
    )
    ap.add_argument(
        "--roundtrip",
        action="store_true",
        help="把 /cut 返回的 SSE 原样 POST 给 /verify 做闭环核对",
    )
    ap.add_argument("--verify-url", default=None, help="自定义 /verify 地址")
    ap.add_argument("--timeout", type=float, default=60.0)
    args = ap.parse_args()

    body = STREAMS[args.scenario]()
    params = {"sids": args.sids}
    with httpx.Client(timeout=args.timeout) as client:
        resp = client.post(
            args.url,
            params=params,
            content=split_bytes(body, args.chunk),
            headers={"content-type": "text/event-stream"},
        )

    ctype = resp.headers.get("content-type", "")
    print(f"== POST {args.url}?sids={args.sids} (scenario={args.scenario}, chunk={args.chunk})")
    print(f"HTTP {resp.status_code}  content-type: {ctype}")
    print(f"X-Cut-Selected-Calls: {resp.headers.get('x-cut-selected-calls')}")
    print(f"X-Cut-New-Indices: {resp.headers.get('x-cut-new-indices')}")

    if "text/event-stream" in ctype:
        sse_text = resp.text
        print("---- 裁剪导出的 SSE（可直接送回 /verify）----")
        print(sse_text, end="" if sse_text.endswith("\n") else "\n")
        if args.roundtrip:
            verify_url = args.verify_url or verify_url_for(args.url)
            with httpx.Client(timeout=args.timeout) as client:
                vr = client.post(
                    verify_url,
                    content=resp.content,
                    headers={"content-type": "text/event-stream"},
                )
            print(f"---- 回送 {verify_url} ----")
            print(f"HTTP {vr.status_code}")
            try:
                print(json.dumps(vr.json(), ensure_ascii=False, indent=2))
            except ValueError:
                print(vr.text)
        return 0 if resp.status_code == 200 else 1

    # 失败路径：JSON 原因，不返回样本
    try:
        print(json.dumps(resp.json(), ensure_ascii=False, indent=2))
    except ValueError:
        print(resp.text)
    return 2 if resp.status_code >= 400 else 0


if __name__ == "__main__":
    raise SystemExit(main())
