"""POST /cut 裁剪接口的端到端与单元自测。

覆盖任务要求的三类关键场景：
  * 超过 8 KiB 的引文先于 sid 到达（流式裁剪 + 回送 /verify 闭环）；
  * 同一 SSE 事件内调用有留有删（含非法参数调用），保留 id/原分片、
    原事件分组与顺序，按原 index 升序从 0 连续编号；
  * 流截断 / 缺结束原因 / 缺 [DONE] / 无入选调用 -> 报明原因、不返回样本。
另外验证任意 HTTP 字节切分导出内容相同、名单多种传法与别名路由。
"""
from __future__ import annotations

import json

from app.cutter import (
    MAX_ACCUMULATED_ARGUMENT_BYTES,
    CutPlanner,
)
from app.sse_parser import IncrementalSSEParser

from helpers import DONE, finish_event, sse_event, tool_fragment


def post_cut(client, body: bytes, sids: str = "S1", chunk: int = 1, path: str = "/cut",
             headers: dict | None = None):
    """以指定字节块大小流式发送原始 SSE 到 /cut。"""
    req_headers = {"content-type": "text/event-stream"}
    if headers:
        req_headers.update(headers)
    gen = (body[i : i + chunk] for i in range(0, len(body), chunk))
    return client.post(
        f"{path}?sids={sids}",
        content=gen,
        headers=req_headers,
    )


def parse_sse_events(body: bytes):
    return list(IncrementalSSEParser(4096).feed(body))


def data_objects(body: bytes) -> list[dict]:
    objects = []
    for event in parse_sse_events(body):
        if event[0] == "data":  # ("data", payload)；("done",) 是一元组
            objects.append(json.loads(event[1]))
    return objects


def multi_tool_event(entries: list[dict]) -> bytes:
    return sse_event(
        {"choices": [{"index": 0, "delta": {"tool_calls": entries}}]}
    )


def cite_tc(idx: int, fragment: str, *, with_id: bool = True) -> dict:
    tc: dict = {"index": idx}
    if with_id:
        tc["id"] = f"call_{idx}"
        tc["type"] = "function"
        tc["function"] = {"name": "cite", "arguments": fragment}
    else:
        tc["function"] = {"arguments": fragment}
    return tc


def build_mixed_body(s1_text: str) -> bytes:
    """同事件三条调用（index 3/5/7）+ 跨两事件的 index 9 调用 + 结束事件。"""
    full_s1 = json.dumps({"sid": "S1", "quote": s1_text}, ensure_ascii=False)
    full_s2 = json.dumps(
        {"sid": "S2", "quote": "大学之道，在明明德，在亲民，在止于至善。"},
        ensure_ascii=False,
    )
    cut = 20
    body = sse_event({"choices": [{"index": 0, "delta": {"role": "assistant"}}]})
    # 同一事件内：3 合法且 S1（留）；5 合法但 S2（删）；7 参数非法（删）
    body += multi_tool_event(
        [
            cite_tc(3, full_s1),
            cite_tc(5, full_s2),
            cite_tc(7, '{"sid": "S1", "quote": }'),
        ]
    )
    # index 9 的 S1 调用跨两个事件，首片带 id
    body += multi_tool_event([cite_tc(9, full_s1[:cut])])
    body += multi_tool_event([cite_tc(9, full_s1[cut:], with_id=False)])
    body += finish_event() + DONE
    return body, full_s1, full_s1[:cut], full_s1[cut:]


# ---------- 1. 同事件有留有删：过滤、重编号、保留 id 与原分片、分组顺序 ----------
def test_cut_mixed_same_event_keep_and_drop(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    body, full_s1, prefix9, suffix9 = build_mixed_body(s1)

    r = post_cut(env["client"], body, sids="S1", chunk=1)
    assert r.status_code == 200, r.text
    assert "text/event-stream" in r.headers["content-type"]
    assert r.headers["x-cut-selected-calls"] == "2"
    assert r.headers["x-cut-new-indices"] == "0,1"

    events = parse_sse_events(r.content)
    assert events[-1] == ("done",)  # [DONE] 仍在末尾

    objs = data_objects(r.content)
    # role 事件被丢弃；保留：混合 tc 事件、index9 两片事件、finish 事件
    assert len(objs) == 4
    assert '"role"' not in r.content.decode("utf-8")
    assert "call_5" not in r.content.decode("utf-8")
    assert "call_7" not in r.content.decode("utf-8")

    finish_obj = objs[-1]
    assert finish_obj["choices"][0]["finish_reason"] == "tool_calls"

    tool_event_objs = [
        o
        for o in objs[:-1]
        if isinstance(o["choices"][0].get("delta"), dict)
        and o["choices"][0]["delta"].get("tool_calls")
    ]
    assert len(tool_event_objs) == 3  # 原三个携带调用的事件分组保持不变

    # 事件 1：同事件只留 index=3 那条，原 id/type/name/arguments 完整保留，
    # index 按原序升序重编号为 0
    kept_first = tool_event_objs[0]["choices"][0]["delta"]["tool_calls"]
    assert len(kept_first) == 1
    tc0 = kept_first[0]
    assert tc0["index"] == 0
    assert tc0["id"] == "call_3"
    assert tc0["type"] == "function"
    assert tc0["function"]["name"] == "cite"
    assert tc0["function"]["arguments"] == full_s1  # 原分片（此处为完整 arguments）

    # 事件 2/3：原 index=9 的两个分片各自留在原事件分组里，编号均为 1，
    # 首片保留 id，续片保持无 id 的原形态
    tc_a = tool_event_objs[1]["choices"][0]["delta"]["tool_calls"][0]
    tc_b = tool_event_objs[2]["choices"][0]["delta"]["tool_calls"][0]
    assert tc_a["index"] == 1 and tc_a["id"] == "call_9"
    assert tc_a["function"]["arguments"] == prefix9
    assert tc_b["index"] == 1
    assert "id" not in tc_b
    assert tc_b["function"]["arguments"] == suffix9
    assert tc_a["function"]["arguments"] + tc_b["function"]["arguments"] == full_s1

    # 导出样本可直接送回 /verify，两条均核对一致
    rv = env["client"].post(
        "/verify",
        content=r.content,
        headers={"content-type": "text/event-stream"},
    )
    assert rv.status_code == 200, rv.text
    vd = rv.json()
    assert vd["status"] == "confirmed"
    items = {it["index"]: it for it in vd["items"]}
    assert sorted(items) == [0, 1]
    assert items[0]["match"] is True
    assert items[1]["match"] is True


# ---------- 2. 名单含两段：同事件两条合法调用按原 index 升序连续编号 ----------
def test_cut_mixed_all_allowed_renumbers_by_original_index(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    body, _, _, _ = build_mixed_body(s1)

    r = post_cut(env["client"], body, sids="S1,S2", chunk=7)
    assert r.status_code == 200, r.text
    assert r.headers["x-cut-selected-calls"] == "3"
    assert r.headers["x-cut-new-indices"] == "0,1,2"

    objs = data_objects(r.content)
    first_tcs = objs[0]["choices"][0]["delta"]["tool_calls"]
    # 同一事件分组保留，内部顺序仍是原数组顺序（原 3 -> 新 0，原 5 -> 新 1）
    assert [tc["index"] for tc in first_tcs] == [0, 1]
    assert [tc["id"] for tc in first_tcs] == ["call_3", "call_5"]
    # 非法的 call_7 仍被剔除（续片条目本来就没有 id 键）
    all_ids = [
        tc.get("id")
        for o in objs
        for tc in (o["choices"][0]["delta"].get("tool_calls") or [])
    ]
    assert "call_7" not in all_ids
    assert "call_3" in all_ids and "call_5" in all_ids and "call_9" in all_ids

    rv = env["client"].post(
        "/verify", content=r.content, headers={"content-type": "text/event-stream"}
    )
    vd = rv.json()
    assert vd["status"] == "confirmed"
    assert sorted(it["index"] for it in vd["items"]) == [0, 1, 2]
    assert all(it["match"] for it in vd["items"])


# ---------- 3. 任意 HTTP 字节切分，导出内容必须逐字节相同 ----------
def test_cut_export_identical_under_arbitrary_splits(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    body, _, _, _ = build_mixed_body(s1)

    baseline = post_cut(env["client"], body, sids="S1", chunk=len(body)).content
    for size in (1, 2, 3, 5, 7, 13, 64, 1024):
        got = post_cut(env["client"], body, sids="S1", chunk=size).content
        assert got == baseline, f"HTTP 切分 {size} 字节时导出内容不一致"


# ---------- 4. 超过 8 KiB 的引文先于 sid 到达：裁剪成功且可闭环 ----------
def test_cut_big_quote_before_sid_over_8kib(env):
    s2_text = (env["settings"].textbook_dir / "S2.txt").read_text(encoding="utf-8")
    long_text = s2_text * 400
    assert len(long_text.encode("utf-8")) > MAX_ACCUMULATED_ARGUMENT_BYTES

    # quote 键先到、sid 在最后；arguments 切成多个小事件，每片 500 字符
    full_args = '{"quote": ' + json.dumps(long_text, ensure_ascii=False) + ', "sid": "S2"}'
    step = 500
    body = b"".join(
        multi_tool_event([cite_tc(0, full_args[i : i + step])])
        for i in range(0, len(full_args), step)
    )
    body += finish_event() + DONE

    r1 = post_cut(env["client"], body, sids="S2", chunk=1)
    r37 = post_cut(env["client"], body, sids="S2", chunk=37)
    assert r1.status_code == 200, r1.text
    assert r37.status_code == 200, r37.text
    # 任意切分导出相同
    assert r1.content == r37.content

    events = parse_sse_events(r1.content)
    assert events[-1] == ("done",)
    # 导出的每个调用分片新编号都是 0；按事件顺序拼回 arguments 与原文一致
    fragments: list[str] = []
    for event in events:
        if event[0] != "data":
            continue
        obj = json.loads(event[1])
        for tc in obj.get("choices", [{}])[0].get("delta", {}).get("tool_calls") or []:
            assert tc["index"] == 0
            fragments.append(tc["function"]["arguments"])
    assert "".join(fragments) == full_args

    # 回送 /verify：大引文完整还原，因教材 S2 较短而在教材长度处判不符
    rv = env["client"].post(
        "/verify", content=r1.content, headers={"content-type": "text/event-stream"}
    )
    assert rv.status_code == 200, rv.text
    item = rv.json()["items"][0]
    assert item["status"] == "verified"
    assert item["match"] is False
    assert item["first_mismatch_index"] == len(s2_text)
    assert item["bytes_written_to_disk"] == len(long_text.encode("utf-8"))


def test_cut_planner_does_not_accumulate_fragments(env):
    """决策趟只累计字节计数、不缓存片段：>8KiB 流逐字节喂入仍正确决策。"""
    s2_text = (env["settings"].textbook_dir / "S2.txt").read_text(encoding="utf-8")
    long_text = s2_text * 400
    full_args = '{"quote": ' + json.dumps(long_text, ensure_ascii=False) + ', "sid": "S2"}'
    body = b"".join(
        multi_tool_event([cite_tc(0, full_args[i : i + 500])])
        for i in range(0, len(full_args), 500)
    ) + finish_event() + DONE

    planner = CutPlanner(max_event_bytes=4096)
    for i in range(0, len(body), 1):  # 1 字节/块极端喂入
        planner.feed(body[i : i + 1])
    plan = planner.finalize(frozenset({"S2"}))

    assert plan.new_index == {0: 0}
    state = plan.calls[0]
    assert state.error is None
    assert state.sid == "S2"
    # 计数等于完整 arguments 文本的 UTF-8 字节数（远大于 8 KiB），
    # 但状态对象上不存在任何承载片段列表/字节串的字段
    assert state.arguments_utf8_bytes == len(full_args.encode("utf-8"))
    assert state.arguments_utf8_bytes > MAX_ACCUMULATED_ARGUMENT_BYTES
    assert not hasattr(state, "fragments")
    assert not hasattr(state, "buffered")


# ---------- 5. 流截断与结束事件缺失：报明原因、不返回样本 ----------
def test_cut_truncated_stream_reports_reason(env):
    # 只有一个完整 SSE 事件承载半成品 arguments，无 finish_reason、无 [DONE]
    body = tool_fragment(0, '{"sid": "S1", "quote": "学而时习之')
    r = post_cut(env["client"], body, sids="S1")
    assert r.status_code == 422
    assert "text/event-stream" not in r.headers.get("content-type", "")
    data = r.json()
    assert data["status"] == "cut_failed"
    assert data["reason"] == "missing_done_marker"
    assert data["details"]["calls_seen"] == [0]


def test_cut_done_without_tool_calls_finish(env):
    full = json.dumps({"sid": "S1", "quote": "学而时习之"}, ensure_ascii=False)
    # 有 [DONE] 但完全没有 finish_reason 事件
    body = tool_fragment(0, full) + DONE
    r = post_cut(env["client"], body, sids="S1")
    assert r.status_code == 422
    assert r.json()["reason"] == "missing_tool_calls_finish_reason"

    # 有结束原因但不是 tool_calls
    body2 = tool_fragment(0, full) + finish_event("stop") + DONE
    r2 = post_cut(env["client"], body2, sids="S1")
    assert r2.status_code == 422
    j2 = r2.json()
    assert j2["reason"] == "unexpected_finish_reason"
    assert j2["details"]["finish_reason"] == "stop"

    # 有 tool_calls 结束原因但缺 [DONE]
    body3 = tool_fragment(0, full) + finish_event()
    r3 = post_cut(env["client"], body3, sids="S1")
    assert r3.status_code == 422
    assert r3.json()["reason"] == "missing_done_marker"


# ---------- 6. 没有调用入选：给出逐条原因，不返回样本 ----------
def test_cut_no_selected_calls_reports_diagnostics(env):
    s2 = "大学之道，在明明德，在亲民，在止于至善。"
    valid_s2 = json.dumps({"sid": "S2", "quote": s2}, ensure_ascii=False)
    body = tool_fragment(0, valid_s2) + finish_event() + DONE
    r = post_cut(env["client"], body, sids="S1")
    assert r.status_code == 422
    data = r.json()
    assert data["reason"] == "no_selected_calls"
    call_diag = data["details"]["calls"][0]
    assert call_diag["index"] == 0
    assert call_diag["sid"] == "S2"
    assert call_diag["reason"] == "sid_not_in_share_list"

    # 名单含 S1，但调用参数非法：同样无入选，诊断为 invalid_arguments
    bad_body = tool_fragment(0, '{"sid": "S1", "quote": }') + finish_event() + DONE
    r2 = post_cut(env["client"], bad_body, sids="S1")
    assert r2.status_code == 422
    d2 = r2.json()
    assert d2["reason"] == "no_selected_calls"
    assert d2["details"]["calls"][0]["reason"] == "invalid_arguments"
    assert d2["details"]["calls"][0]["error"].startswith("invalid_arguments")


def test_cut_empty_stream_no_selected(env):
    r = post_cut(env["client"], finish_event() + DONE, sids="S1")
    assert r.status_code == 422
    assert r.json()["reason"] == "no_selected_calls"


# ---------- 7. 共享名单参数校验与多种传法 ----------
def test_cut_share_sids_parameter_validation(env):
    body = tool_fragment(0, '{"sid": "S1", "quote": "x"}') + finish_event() + DONE

    # 完全不带名单
    r = env["client"].post("/cut", content=body,
                           headers={"content-type": "text/event-stream"})
    assert r.status_code == 400
    assert r.json()["status"] == "cut_failed"

    # 空名单
    r2 = post_cut(env["client"], body, sids="")
    assert r2.status_code == 400
    assert r2.json()["reason"] in ("empty_share_sids", "missing_share_sids")

    # 非法段号字符
    r3 = env["client"].post(
        "/cut",
        params={"sids": "S1,bad sid!"},
        content=body,
        headers={"content-type": "text/event-stream"},
    )
    assert r3.status_code == 400
    assert r3.json()["reason"] == "invalid_share_sids"


def test_cut_sids_via_header_repeated_params_and_json_envelope(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    body, _, _, _ = build_mixed_body(s1)

    # X-Share-Sids 头
    r = env["client"].post(
        "/cut",
        content=body,
        headers={"content-type": "text/event-stream", "x-share-sids": "S1"},
    )
    assert r.status_code == 200, r.text
    assert r.headers["x-cut-selected-calls"] == "2"

    # 重复 sids 参数 + 逗号混用
    r2 = env["client"].post(
        "/cut?sids=S1&sids=S2",
        content=body,
        headers={"content-type": "text/event-stream"},
    )
    assert r2.status_code == 200, r2.text
    assert r2.headers["x-cut-selected-calls"] == "3"

    # JSON 信封：{"sids": [...], "sse": "..."}，导出与原始 SSE 模式一致
    envelope = json.dumps({"sids": ["S1"], "sse": body.decode("utf-8")}).encode("utf-8")
    r3 = env["client"].post(
        "/cut",
        content=envelope,
        headers={"content-type": "application/json"},
    )
    assert r3.status_code == 200, r3.text
    assert "text/event-stream" in r3.headers["content-type"]
    baseline = post_cut(env["client"], body, sids="S1", chunk=len(body)).content
    assert r3.content == baseline

    # JSON 信封缺 sse
    bad_env = json.dumps({"sids": ["S1"]}).encode()
    r4 = env["client"].post(
        "/cut", content=bad_env, headers={"content-type": "application/json"}
    )
    assert r4.status_code == 400
    assert r4.json()["reason"] == "missing_sse"


def test_cut_extract_alias_route(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    body, _, _, _ = build_mixed_body(s1)
    r = env["client"].post(
        "/extract?sids=S1",
        content=body,
        headers={"content-type": "text/event-stream"},
    )
    assert r.status_code == 200, r.text
    assert r.headers["x-cut-selected-calls"] == "2"


def test_cut_alternative_parameter_keys(env):
    s1 = (env["settings"].textbook_dir / "S1.txt").read_text(encoding="utf-8")
    body, _, _, _ = build_mixed_body(s1)
    # query 别名 segments / sid_list
    for query in ("segments=S1", "sid_list=S1"):
        r = env["client"].post(
            f"/cut?{query}",
            content=body,
            headers={"content-type": "text/event-stream"},
        )
        assert r.status_code == 200, (query, r.text)
        assert r.headers["x-cut-selected-calls"] == "2"
    # JSON 信封别名 share_sids + stream
    envelope = json.dumps({"share_sids": ["S1"], "stream": body.decode("utf-8")}).encode()
    r = env["client"].post(
        "/cut", content=envelope, headers={"content-type": "application/json"}
    )
    assert r.status_code == 200, r.text
    assert r.headers["x-cut-selected-calls"] == "2"


# ---------- 8. 单事件超 4 KiB 仍按既有约定 413 ----------
def test_cut_oversized_event_413(env):
    big = b"data: " + b"x" * 4096 + b"\n\n"
    r = post_cut(env["client"], big, sids="S1", chunk=1)
    assert r.status_code == 413
    assert r.json()["status"] == "stream_error"
    assert "event_too_large" in r.json()["error"]


# ---------- 9. 根路由可发现新接口 ----------
def test_root_lists_cut_endpoint(env):
    r = env["client"].get("/")
    assert r.status_code == 200
    text = r.text
    assert "/cut" in text and "/verify" in text
    schema = env["client"].get("/openapi.json").json()
    assert "/cut" in schema["paths"]
    # /extract 是兼容别名（路由可达，由 test_cut_extract_alias_route 覆盖）
    assert any(
        getattr(route, "path", "") == "/extract"
        for route in env["client"].app.routes
    )
