"""从单 choice cite SSE 录制中裁出可共享的回归样本。

裁剪流程分两趟，均复用 :mod:`app.sse_parser` 与
:mod:`app.args_parser` 的增量解析器，因此任意 HTTP 字节切分下结论与
导出内容都完全一致：

1. **决策趟**：边读请求字节边喂入增量 SSE 解析器；每个原 ``index`` 维护
   独立的增量 arguments 解析器，校验完整 arguments 是否为约定形状
   （仅含字符串 ``sid``/``quote``、键不重复、转义/UTF-8 合法）并取出
   ``sid``。本趟**不保存任何 arguments 片段**——片段解码后立即喂给状态机，
   每条调用跨事件在内存中暂存的片段合计为 0 字节（至多只有当前事件内的
   单个片段，受单事件 ``max_event_bytes`` 约束，默认 4 KiB）；
   ``arguments_utf8_bytes`` 只累计片段按 UTF-8 计的字节数，用于可观测与
   自测，不持有内容。
2. **导出趟**：请求原始字节已在端点处落到临时假脱机文件，本趟按原事件
   顺序重新解析；对每个携带 ``tool_calls`` 的事件，按原 ``index`` 过滤出
   入选调用，保留每个 tc 条目原有的 ``id``/``type``/``function`` 与
   ``arguments`` 原分片字符串（仅把 ``index`` 改写为按原 index 升序、
   从 0 连续的新编号），事件分组与先后顺序不变；结束事件
   （``finish_reason=tool_calls`` 的 data 事件）与 ``[DONE]`` 原样保留，
   其余无关注事件（如 role 增量）丢弃。

任何前置条件不满足（名单非法、缺 ``[DONE]``、缺 tool_calls 结束原因、
没有调用入选等）都抛出 :class:`CutError`，由路由回 JSON 原因，不产出
SSE 样本。
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import BinaryIO, Iterator, Optional

from .args_parser import ArgumentsError, IncrementalArgumentsParser
from .quote_sink import QuoteBufferOverflow
from .sse_parser import IncrementalSSEParser

logger = logging.getLogger("citecheck.cut")

#: 共享段号名单允许的段号形状（与 textbook._SAFE_SID 保持一致）
SAFE_SID = re.compile(r"^[A-Za-z0-9_-]+$")

#: 每条调用 arguments 片段跨事件在内存中暂存的合计上限（UTF-8 字节）。
#: 当前实现采用流式消费 + 请求字节假脱机落盘：片段解码后立即喂入增量
#: JSON 状态机，任何调用都不持有跨事件片段集合，因此实际暂存合计为 0，
#: 远低于本上限（单个片段至多是一个 SSE 事件内的内容，受
#: ``max_event_bytes`` 默认 4 KiB 约束）。该常量是对外内存约定与
#: 自测基线（见 tests/test_cut.py）。
MAX_ACCUMULATED_ARGUMENT_BYTES = 8 * 1024


class CutRequestError(ValueError):
    """请求参数本身非法（如共享名单缺失或含非法段号）。"""

    def __init__(self, code: str, message: str, status_code: int = 400) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code


class CutError(Exception):
    """录制流不满足裁剪前置条件；携带机器可读原因码。"""

    def __init__(
        self,
        code: str,
        message: str,
        status_code: int = 422,
        details: Optional[dict] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.details = details or {}


class _NullQuoteSink:
    """裁剪决策只校验 arguments 形状与 sid，不需要引文内容落盘。

    与 :class:`app.quote_sink.QuoteSink` 鸭子兼容（参数解析器只调用
    ``emit``），引文码点在此被立即丢弃，内存不随引文长度增长。
    """

    def emit(self, ch: str) -> None:  # noqa: D401 - 鸭子接口
        return None


def _null_sink_factory() -> _NullQuoteSink:
    return _NullQuoteSink()


def normalize_share_sids(value) -> frozenset[str]:
    """把 query/header/JSON 中各种形态的名单归一为去重的段号集合。

    接受：字符串（逗号分隔，允许空白）、字符串列表（每项也可逗号分隔）。
    空名单或含非法段号时抛 :class:`CutRequestError`。
    """
    if value is None:
        raise CutRequestError(
            "missing_share_sids",
            "缺少可共享段号名单：请通过 ?sids=S1,S2（或重复 sids 参数、"
            "X-Share-Sids 头、JSON 体的 sids 字段）提供",
        )

    tokens: list[str] = []
    if isinstance(value, str):
        tokens.extend(value.split(","))
    elif isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            if not isinstance(item, str):
                raise CutRequestError(
                    "invalid_share_sids",
                    f"共享名单中的段号必须是字符串，收到 {type(item).__name__}",
                )
            tokens.extend(item.split(","))
    else:
        raise CutRequestError(
            "invalid_share_sids",
            "共享名单必须是逗号分隔字符串或字符串列表",
        )

    sids: set[str] = set()
    for token in tokens:
        sid = token.strip()
        if not sid:
            continue  # 容忍首尾/重复逗号产生的空段
        if not SAFE_SID.match(sid):
            raise CutRequestError(
                "invalid_share_sids",
                f"非法段号 {sid!r}：只允许字母、数字、下划线与短横线",
            )
        sids.add(sid)

    if not sids:
        raise CutRequestError(
            "empty_share_sids",
            "可共享段号名单为空：至少需要一个段号，例如 ?sids=S1",
        )
    return frozenset(sids)


@dataclass
class CallCutState:
    """单个原 index 调用的决策状态（不持有 arguments 片段内容）。"""

    index: int
    parser: IncrementalArgumentsParser
    error: Optional[str] = None
    sid: Optional[str] = None
    #: 已喂入片段按 UTF-8 计的字节合计（只计数，不缓存内容）
    arguments_utf8_bytes: int = 0

    def finalize(self) -> None:
        if self.error is not None:
            return
        try:
            self.parser.finish()
        except ArgumentsError as exc:
            self.error = f"invalid_arguments: {exc}"
            return
        self.sid = self.parser.sid


@dataclass
class CutPlan:
    """决策结果：原 index -> 新连续编号。"""

    new_index: dict[int, int]
    selected_original_indices: tuple[int, ...]
    calls: dict[int, CallCutState] = field(default_factory=dict)

    @property
    def selected_count(self) -> int:
        return len(self.new_index)


class CutPlanner:
    """决策趟：增量消费原始 SSE 字节并给出裁剪计划。"""

    def __init__(self, max_event_bytes: int) -> None:
        self._sse = IncrementalSSEParser(max_event_bytes)
        self.calls: dict[int, CallCutState] = {}
        self.finish_reason: Optional[str] = None
        self.done_marker = False

    def feed(self, raw: bytes) -> None:
        for event in self._sse.feed(raw):
            if event[0] == "done":
                self.done_marker = True
            else:
                self._plan_data_event(event[1])

    def _plan_data_event(self, payload: bytes) -> None:
        try:
            obj = json.loads(payload)
        except (ValueError, UnicodeDecodeError) as exc:
            raise CutRequestError(
                "invalid_event_json",
                f"SSE 事件载荷不是合法 JSON：{exc}",
                status_code=400,
            ) from exc

        if not isinstance(obj, dict):
            return
        choices = obj.get("choices")
        if not isinstance(choices, list) or not choices:
            return
        choice = choices[0]
        if not isinstance(choice, dict):
            return

        delta = choice.get("delta")
        if isinstance(delta, dict):
            tool_calls = delta.get("tool_calls")
            if isinstance(tool_calls, list):
                for tc in tool_calls:
                    if not isinstance(tc, dict):
                        continue
                    idx = tc.get("index")
                    if not isinstance(idx, int) or isinstance(idx, bool):
                        continue
                    state = self.calls.get(idx)
                    if state is None:
                        state = CallCutState(
                            index=idx,
                            parser=IncrementalArgumentsParser(
                                sink_factory=_null_sink_factory
                            ),
                        )
                        self.calls[idx] = state

                    fn = tc.get("function")
                    fragment = fn.get("arguments") if isinstance(fn, dict) else None
                    if isinstance(fragment, str) and fragment and state.error is None:
                        fragment_bytes = fragment.encode("utf-8")
                        # 只累计 UTF-8 字节数用于诊断/自测；片段内容不保存，
                        # 所以“跨事件暂存片段合计”始终为 0（≤ 8 KiB 约定）。
                        state.arguments_utf8_bytes += len(fragment_bytes)
                        try:
                            state.parser.feed(fragment_bytes)
                        except ArgumentsError as exc:
                            state.error = f"invalid_arguments: {exc}"
                        except QuoteBufferOverflow as exc:  # pragma: no cover - 空 sink
                            state.error = f"arguments_overflow: {exc}"

        reason = choice.get("finish_reason")
        if reason is not None:
            # 与 /verify 一致：以最后一个 finish_reason 为准
            self.finish_reason = reason

    def finalize(self, share_sids: frozenset[str]) -> CutPlan:
        for idx in sorted(self.calls):
            self.calls[idx].finalize()

        selected = sorted(
            idx
            for idx, state in self.calls.items()
            if state.error is None
            and state.sid is not None
            and state.sid in share_sids
        )

        # 前置条件按“流完整性 -> 结束原因 -> 至少一条入选”的顺序判定，
        # 使截断录制得到最直接的根因。
        if not self.done_marker:
            raise CutError(
                "missing_done_marker",
                "录制流缺少 data: [DONE] 结束标记（流可能被截断），不返回样本",
                details={
                    "finish_reason": self.finish_reason,
                    "calls_seen": sorted(self.calls),
                },
            )

        if self.finish_reason != "tool_calls":
            if self.finish_reason is None:
                raise CutError(
                    "missing_tool_calls_finish_reason",
                    "录制流缺少 finish_reason=tool_calls 的结束事件，不返回样本",
                    details={"done_marker": True, "calls_seen": sorted(self.calls)},
                )
            raise CutError(
                "unexpected_finish_reason",
                f"结束原因是 {self.finish_reason!r}，不是 tool_calls，不返回样本",
                details={"finish_reason": self.finish_reason},
            )

        if not selected:
            diagnostics = []
            for idx in sorted(self.calls):
                state = self.calls[idx]
                if state.error is not None:
                    reason = "invalid_arguments"
                elif state.sid is None:
                    reason = "missing_sid"
                else:
                    reason = "sid_not_in_share_list"
                diagnostics.append(
                    {
                        "index": idx,
                        "reason": reason,
                        "sid": state.sid,
                        "error": state.error,
                        "arguments_utf8_bytes": state.arguments_utf8_bytes,
                    }
                )
            raise CutError(
                "no_selected_calls",
                "没有调用同时满足“参数合法”且“sid 在共享名单内”，不返回样本",
                details={"share_sids": sorted(share_sids), "calls": diagnostics},
            )

        plan = CutPlan(
            new_index={orig: new for new, orig in enumerate(selected)},
            selected_original_indices=tuple(selected),
            calls=self.calls,
        )
        logger.info(
            "cut plan: selected original indices=%s -> new indices=%s (share=%s)",
            selected,
            list(range(len(selected))),
            sorted(share_sids),
        )
        return plan


def _frame(payload: bytes) -> bytes:
    return b"data: " + payload + b"\n\n"


def _frame_json(obj: dict) -> bytes:
    return _frame(json.dumps(obj, ensure_ascii=False).encode("utf-8"))


def render_cut_sse(
    source: BinaryIO,
    plan: CutPlan,
    max_event_bytes: int,
    read_chunk: int = 64 * 1024,
) -> Iterator[bytes]:
    """导出趟：把假脱机/字节源中的原始 SSE 重写为裁剪后的 SSE 字节流。

    逐个事件产出已分帧字节；被整体丢弃的事件产出空内容（调用方跳过）。
    """
    parser = IncrementalSSEParser(max_event_bytes)
    source.seek(0)
    while True:
        chunk = source.read(read_chunk)
        if not chunk:
            break
        for event in parser.feed(chunk):
            rendered = _render_event(event, plan)
            if rendered:
                yield rendered


def _render_event(event: tuple, plan: CutPlan) -> bytes:
    kind = event[0]
    if kind == "done":
        # [DONE] 结束事件原样输出
        return b"data: [DONE]\n\n"

    payload: bytes = event[1]
    try:
        obj = json.loads(payload)
    except (ValueError, UnicodeDecodeError):
        # 决策趟已成功解析同一字节流；理论上不可达，保守丢弃。
        logger.warning("cut export skipped unparsable event")
        return b""
    if not isinstance(obj, dict):
        return b""

    choices = obj.get("choices")
    choice = choices[0] if isinstance(choices, list) and choices else None
    if not isinstance(choice, dict):
        # 无 choices 的数据事件与裁剪无关，丢弃
        return b""

    delta = choice.get("delta")
    tool_calls = delta.get("tool_calls") if isinstance(delta, dict) else None

    if isinstance(tool_calls, list):
        kept: list[dict] = []
        for tc in tool_calls:
            if not isinstance(tc, dict):
                continue
            idx = tc.get("index")
            if not isinstance(idx, int) or isinstance(idx, bool):
                continue
            new_idx = plan.new_index.get(idx)
            if new_idx is None:
                # 同一事件里未入选的调用：分别取舍，直接剔除
                continue
            tc_out = dict(tc)
            # 仅改写编号；id 与 function.arguments 原分片等字段原样保留
            tc_out["index"] = new_idx
            kept.append(tc_out)

        if kept:
            assert isinstance(delta, dict)
            delta["tool_calls"] = kept
            return _frame_json(obj)

        # 该事件的调用全部未入选：若同时携带结束原因，仍作为结束事件透传
        if choice.get("finish_reason") is not None:
            return _frame(payload)
        return b""

    # 不带 tool_calls 的事件：仅保留携带 finish_reason 的结束事件，
    # 其余（role 增量、心跳外的杂项）一律不进样本。
    if choice.get("finish_reason") is not None:
        return _frame(payload)
    return b""
