"""端到端关键请求自测。"""
from __future__ import annotations

import json
from pathlib import Path

from helpers import DONE, finish_event, post_split, sse_event, tool_fragment


# ---------- 1. 两条 cite 调用交错，各自匹配 ----------
def test_interleaved_calls_match(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    s2 = (env["settings"].textbook_dir / "S2.txt").read_text(encoding="utf-8")

    # 两条调用各自的完整 arguments，再在任意位置切成两片
    full0 = json.dumps({"sid": "S1", "quote": s1}, ensure_ascii=False)
    full1 = json.dumps({"quote": s2, "sid": "S2"}, ensure_ascii=False)
    cut0, cut1 = 17, 13
    body = b""
    body += tool_fragment(0, full0[:cut0])
    body += tool_fragment(1, full1[:cut1])
    body += tool_fragment(0, full0[cut0:])
    body += tool_fragment(1, full1[cut1:])
    body += finish_event() + DONE

    r = post_split(env["client"], body, chunk=1)
    assert r.status_code == 200
    data = r.json()
    assert data["status"] == "confirmed"
    items = {it["index"]: it for it in data["items"]}
    assert items[0]["match"] is True
    assert items[1]["match"] is True
    # 字符对数 = 引文长度；写盘字节 = UTF-8 编码长度
    assert items[0]["compared_codepoint_pairs"] == len(s1)
    assert items[1]["compared_codepoint_pairs"] == len(s2)
    assert items[0]["bytes_written_to_disk"] == len(s1.encode("utf-8"))
    assert Path(items[1]["quote_path"]).read_text(encoding="utf-8") == s2


# ---------- 2. 任意字节切分结论一致 ----------
def _canonical(payload: dict) -> dict:
    """抹掉每次随机的暂存文件路径，只保留可比较的核对结论。"""
    payload = json.loads(json.dumps(payload, ensure_ascii=False))
    for item in payload.get("items", []):
        item.pop("quote_path", None)
    return payload


def test_arbitrary_splitting_deterministic(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    body = b""
    body += tool_fragment(0, json.dumps({"quote": s1, "sid": "S1"}, ensure_ascii=False))
    body += finish_event() + DONE
    baseline = _canonical(post_split(env["client"], body, chunk=len(body)).json())
    for size in (1, 2, 3, 5, 7, 64, 1024):
        got = _canonical(post_split(env["client"], body, chunk=size).json())
        assert got == baseline, f"chunk={size} 结果不一致"
    assert baseline["status"] == "confirmed"
    assert baseline["items"][0]["match"] is True


# ---------- 3. 首处不符的码点下标（含一方先结束） ----------
def test_mismatch_index_and_short_quote(env):
    # 第三个字写错：学(0) 而(1) 时->诗(2)
    body = (
        tool_fragment(0, '{"sid": "S1", "quote": "学而诗习之"}')
        + finish_event()
        + DONE
    )
    r = post_split(env["client"], body)
    item = r.json()["items"][0]
    assert item["match"] is False
    assert item["first_mismatch_index"] == 2
    assert item["compared_codepoint_pairs"] == 3

    # 引文是原文的严格前缀：一方先结束也算不符
    prefix = "学而时习之"
    body = (
        tool_fragment(0, json.dumps({"sid": "S1", "quote": prefix}, ensure_ascii=False))
        + finish_event()
        + DONE
    )
    item = post_split(env["client"], body).json()["items"][0]
    assert item["match"] is False
    assert item["first_mismatch_index"] == len(prefix)
    assert item["compared_codepoint_pairs"] == len(prefix) + 1


# ---------- 4. 段号未知只退该条，其余照常 ----------
def test_unknown_sid_only_rejects_one_item(env):
    body = b""
    body += tool_fragment(0, '{"sid": "NOPE", "quote": "x"}')
    body += tool_fragment(1, '{"sid": "S2", "quote": "大学之道，在明明德，在亲民，在止于至善。"}')
    body += finish_event() + DONE
    items = post_split(env["client"], body).json()["items"]
    by_index = {it["index"]: it for it in items}
    assert by_index[0]["status"] == "rejected"
    assert by_index[0]["error"] == "unknown_sid"
    assert by_index[1]["status"] == "verified"
    assert by_index[1]["match"] is True


# ---------- 5. 参数有误只退该条 ----------
def test_invalid_arguments_only_rejects_one_item(env):
    body = b""
    body += tool_fragment(0, '{"sid": "S1", "quote": }')  # 非法 JSON
    body += tool_fragment(1, '{"sid": "S2", "quote": "大学之道，在明明德，在亲民，在止于至善。"}')
    body += finish_event() + DONE
    items = post_split(env["client"], body).json()["items"]
    by_index = {it["index"]: it for it in items}
    assert by_index[0]["status"] == "rejected"
    assert by_index[0]["error"].startswith("invalid_arguments")
    assert by_index[1]["status"] == "verified"


def test_missing_key_rejected(env):
    body = (
        tool_fragment(0, '{"sid": "S1"}')
        + finish_event()
        + DONE
    )
    item = post_split(env["client"], body).json()["items"][0]
    assert item["status"] == "rejected"
    assert "both sid and quote" in item["error"]


# ---------- 6. >8 KiB 引文先于 sid 到达：边收边落盘 ----------
def test_large_quote_before_sid(env):
    s2_text = (env["settings"].textbook_dir / "S2.txt").read_text(encoding="utf-8")
    # 以完整 S2 为前缀重复，保证先逐字匹配、最后因教材先结束而不符
    long_text = s2_text * 400
    assert len(long_text.encode("utf-8")) > 8 * 1024
    full = '{"quote": ' + json.dumps(long_text, ensure_ascii=False) + ', "sid": "S2"}'
    step = 500
    body = b"".join(
        tool_fragment(0, full[i : i + step]) for i in range(0, len(full), step)
    )
    body += finish_event() + DONE
    r = post_split(env["client"], body, chunk=37)
    item = r.json()["items"][0]
    assert item["status"] == "verified"
    assert item["match"] is False  # S2 原文较短，一方先结束
    # 教材先结束：首处不符下标 = 教材长度（引文的下一个配对位置）
    assert item["first_mismatch_index"] == len(s2_text)
    assert item["bytes_written_to_disk"] == len(long_text.encode("utf-8"))
    assert Path(item["quote_path"]).read_text(encoding="utf-8") == long_text
    # 暂存目录中该条只有一个文件
    assert len(list(env["quotes"].iterdir())) == 1


# ---------- 7. 转义跨事件（\n 与 \" 切在两个事件中） ----------
def test_escape_split_across_events(env):
    text = "学而时习之，不亦说乎？有朋自远方来，不亦乐乎？人不知而不愠，不亦君子乎？\n"
    full = json.dumps({"sid": "S1", "quote": text}, ensure_ascii=False)
    cut = full.index("\\n") + 1  # 反斜杠与 n 分属两个事件
    body = (
        tool_fragment(0, full[:cut])
        + tool_fragment(0, full[cut:])
        + finish_event()
        + DONE
    )
    item = post_split(env["client"], body, chunk=1).json()["items"][0]
    assert item["status"] == "verified"
    assert item["match"] is True
    assert item["bytes_written_to_disk"] == len(text.encode("utf-8"))

    # \" 转义跨事件
    text2 = '他说："好学"'
    seg = env["settings"].textbook_dir / "S3.txt"
    seg.write_text(text2, encoding="utf-8")
    full2 = json.dumps({"sid": "S3", "quote": text2}, ensure_ascii=False)
    cut2 = full2.index('\\"') + 1
    body2 = (
        tool_fragment(0, full2[:cut2])
        + tool_fragment(0, full2[cut2:])
        + finish_event()
        + DONE
    )
    item2 = post_split(env["client"], body2).json()["items"][0]
    assert item2["match"] is True


# ---------- 8. \\uXXXX 与代理对跨片段 ----------
def test_unicode_escape_split(env):
    text = "A😀B"  # 😀 = U+1F600，ensure_ascii 时编码为代理对 😀
    seg = env["settings"].textbook_dir / "S4.txt"
    seg.write_text(text, encoding="utf-8")
    full = json.dumps({"sid": "S4", "quote": text}, ensure_ascii=True)
    assert "\\ud83d" in full and "\\ude00" in full
    cut = full.index("\\ud83d") + 3  # 切在 \u 转义内部
    body = (
        tool_fragment(0, full[:cut])
        + tool_fragment(0, full[cut:])
        + finish_event()
        + DONE
    )
    item = post_split(env["client"], body).json()["items"][0]
    assert item["match"] is True
    assert item["compared_codepoint_pairs"] == 3
    assert Path(item["quote_path"]).read_text(encoding="utf-8") == text

    # 代理对本身也被切成两半：高代理的尾十六进制与低代理分属两个事件
    cut2 = full.index("\\ude00") + 2
    body2 = (
        tool_fragment(0, full[:cut2])
        + tool_fragment(0, full[cut2:])
        + finish_event()
        + DONE
    )
    item2 = post_split(env["client"], body2).json()["items"][0]
    assert item2["match"] is True


# ---------- 9. 流截断：整批待核 ----------
def test_truncated_stream_is_pending(env):
    body = tool_fragment(0, '{"sid": "S1", "quote": "学而时习之')
    r = post_split(env["client"], body)
    data = r.json()
    assert data["status"] == "pending"
    assert data["reason"] == "stream_truncated"
    assert data["items"][0]["status"] == "pending"
    assert data["items"][0]["bytes_written_to_disk"] > 0

    # 有 [DONE] 但 finish_reason 不是 tool_calls：同样不能确认
    body2 = (
        tool_fragment(0, '{"sid": "S1", "quote": "学而时习之"}')
        + finish_event("stop")
        + DONE
    )
    data2 = post_split(env["client"], body2).json()
    assert data2["status"] == "pending"
    assert "unexpected_finish_reason" in data2["reason"]


# ---------- 10. 单事件超 4 KiB ----------
def test_oversized_event_rejected(env):
    big = b"data: " + b"x" * 4096 + b"\n\n"
    r = post_split(env["client"], big)
    assert r.status_code == 413
    assert r.json()["status"] == "stream_error"


# ---------- 11. 内存暂存上限：缓冲不会超过 8 KiB ----------
def test_quote_buffer_kept_within_limit(env, monkeypatch):
    import app.quote_sink as qs

    max_seen = {"value": 0}
    orig_emit = qs.QuoteSink.emit

    def tracking_emit(self, ch):
        orig_emit(self, ch)
        max_seen["value"] = max(max_seen["value"], self._buf_bytes)

    monkeypatch.setattr(qs.QuoteSink, "emit", tracking_emit)
    long_text = "格物致知诚意正心。" * 2000  # 24 KiB
    seg = env["settings"].textbook_dir / "S5.txt"
    seg.write_text(long_text, encoding="utf-8")
    full = json.dumps({"sid": "S5", "quote": long_text}, ensure_ascii=False)
    # 长 arguments 拆到多个 SSE 事件（每个远小于 4 KiB）
    body = b"".join(
        tool_fragment(0, full[i : i + 400]) for i in range(0, len(full), 400)
    )
    body += finish_event() + DONE
    item = post_split(env["client"], body).json()["items"][0]
    assert item["match"] is True
    assert max_seen["value"] <= 8 * 1024
    assert item["bytes_written_to_disk"] == len(long_text.encode("utf-8"))


# ---------- 12. 健康检查与段号清单 ----------
def test_health_and_segments(env):
    assert env["client"].get("/health").json() == {"status": "ok"}
    segs = env["client"].get("/segments").json()["segments"]
    assert segs == ["S1", "S2"]


# ---------- 13. 空引文：一方先结束于下标 0；空对空则一致 ----------
def test_empty_quote_mismatch_at_zero(env):
    (env["settings"].textbook_dir / "E.txt").write_text("", encoding="utf-8")
    body = (
        tool_fragment(0, json.dumps({"sid": "S2", "quote": ""}, ensure_ascii=False))
        + finish_event()
        + DONE
    )
    item = post_split(env["client"], body).json()["items"][0]
    assert item["match"] is False
    assert item["first_mismatch_index"] == 0
    assert item["compared_codepoint_pairs"] == 1

    body2 = (
        tool_fragment(0, json.dumps({"sid": "E", "quote": ""}, ensure_ascii=False))
        + finish_event()
        + DONE
    )
    item2 = post_split(env["client"], body2).json()["items"][0]
    assert item2["match"] is True
    assert item2["compared_codepoint_pairs"] == 0
