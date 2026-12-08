"""引文核对服务（FastAPI）。

POST /verify 接收 OpenAI Chat Completions 单 choice 的 SSE 字节流
（请求体即原始 SSE，可在任意字节处切分），按 index 增量还原交错的
cite tool_call，逐条与本地教材原文核对。
"""
from __future__ import annotations

import io
import json
import tempfile
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .args_parser import ArgumentsError, IncrementalArgumentsParser
from .compare import compare_quote
from .config import Settings, get_settings
from .cutter import (
    CutError,
    CutPlanner,
    CutRequestError,
    normalize_share_sids,
    render_cut_sse,
)
from .quote_sink import QuoteBufferOverflow, QuoteSink
from .sse_parser import IncrementalSSEParser, SSEEventTooLarge
from .textbook import is_known_sid, segment_path


@dataclass
class CallState:
    index: int
    parser: Optional[IncrementalArgumentsParser] = None
    sink: Optional[QuoteSink] = None
    sink_path: Optional[str] = None
    error: Optional[str] = None          # 该条自身的参数/缓冲错误，只退该条
    bytes_written: int = 0


@dataclass
class BatchState:
    calls: dict[int, CallState] = field(default_factory=dict)
    finish_reason: Optional[str] = None
    done_marker: bool = False
    stream_error: Optional[str] = None


def _build_app(settings: Settings) -> FastAPI:
    app = FastAPI(title="citecheck", version="1.0.0")

    def ensure_dirs() -> None:
        settings.quote_dir.mkdir(parents=True, exist_ok=True)
        if not settings.textbook_dir.is_dir():
            raise RuntimeError(f"textbook dir not found: {settings.textbook_dir}")

    def make_sink(call: CallState) -> QuoteSink:
        # 同一条引文无论分多少片段，都写入同一个暂存文件
        if call.sink is None:
            name = f"quote-{uuid.uuid4().hex}.txt"
            path = settings.quote_dir / name
            call.sink_path = str(path)
            call.sink = QuoteSink(path, settings.max_quote_buffer_bytes)
        return call.sink

    def handle_chunk(batch: BatchState, raw: bytes) -> None:
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise ValueError(f"event data is not valid JSON: {exc}") from exc

        choices = payload.get("choices")
        if not isinstance(choices, list) or not choices:
            return
        choice = choices[0]  # 单 choice 流，其余 choice 忽略

        delta = choice.get("delta") or {}
        for tc in delta.get("tool_calls") or []:
            if not isinstance(tc, dict) or "index" not in tc:
                continue
            idx = tc["index"]
            if not isinstance(idx, int) or isinstance(idx, bool):
                continue
            call = batch.calls.get(idx)
            if call is None:
                call = CallState(index=idx)
                batch.calls[idx] = call
                call.parser = IncrementalArgumentsParser(
                    sink_factory=lambda c=call: make_sink(c)
                )
            fn = tc.get("function") or {}
            fragment = fn.get("arguments")
            if isinstance(fragment, str) and fragment and call.error is None:
                try:
                    assert call.parser is not None
                    call.parser.feed(fragment.encode("utf-8"))
                except ArgumentsError as exc:
                    call.error = f"invalid_arguments: {exc}"
                except QuoteBufferOverflow as exc:
                    call.error = f"quote_buffer_overflow: {exc}"

        reason = choice.get("finish_reason")
        if reason is not None:
            batch.finish_reason = reason

    def finalize_call(call: CallState, settings: Settings) -> dict:
        """一条 tool_call 收尾：落盘、查段号、逐码点核对。"""
        result: dict = {"index": call.index, "status": "rejected"}
        if call.sink_path is not None:
            result["quote_path"] = call.sink_path
        result["bytes_written_to_disk"] = call.bytes_written
        result["compared_codepoint_pairs"] = 0

        if call.error is not None:
            # 出错条目也要关闭已打开的暂存文件，并回报已写盘字节
            if call.sink is not None and not call.sink.closed:
                try:
                    call.bytes_written = call.sink.close()
                except OSError:
                    pass
                result["bytes_written_to_disk"] = call.bytes_written
            result["error"] = call.error
            return result

        parser = call.parser
        assert parser is not None
        try:
            parser.finish()
        except ArgumentsError as exc:
            result["error"] = f"invalid_arguments: {exc}"
            return result

        if call.sink is not None:
            call.bytes_written = call.sink.close()
        result["bytes_written_to_disk"] = call.bytes_written
        if parser.sid is None or call.sink is None:
            result["error"] = "invalid_arguments: missing sid or quote"
            return result

        sid = parser.sid
        result["sid"] = sid
        if not is_known_sid(sid, settings.textbook_dir):
            # 段号未知：只退该条，其余条目照常核对
            result["error"] = "unknown_sid"
            return result

        verdict = compare_quote(
            Path(call.sink_path),
            segment_path(sid, settings.textbook_dir),
            settings,
        )
        result["status"] = "verified"
        result.update(verdict)
        return result

    async def process_stream(request: Request, settings: Settings) -> JSONResponse:
        ensure_dirs()
        batch = BatchState()
        sse = IncrementalSSEParser(settings.max_event_bytes)
        try:
            async for chunk in request.stream():
                for event in sse.feed(chunk):
                    if event[0] == "done":
                        batch.done_marker = True
                    else:
                        handle_chunk(batch, event[1])
        except SSEEventTooLarge as exc:
            return JSONResponse(
                status_code=413,
                content={"status": "stream_error", "error": f"event_too_large: {exc}"},
            )
        except ValueError as exc:
            return JSONResponse(
                status_code=400,
                content={"status": "stream_error", "error": str(exc)},
            )

        confirmed = (
            batch.done_marker
            and batch.finish_reason == "tool_calls"
            and batch.stream_error is None
        )

        if not confirmed:
            # 流截断（缺 [DONE] 或 finish_reason）：整批待核，不做比对结论
            if batch.stream_error is not None:
                reason = batch.stream_error
            elif not batch.done_marker:
                reason = "stream_truncated"
            else:
                reason = f"unexpected_finish_reason: {batch.finish_reason!r}"
            items = []
            for idx in sorted(batch.calls):
                call = batch.calls[idx]
                if call.sink is not None and not call.sink.closed:
                    try:
                        call.bytes_written = call.sink.close()
                    except OSError:
                        pass
                items.append(
                    {
                        "index": idx,
                        "status": "pending",
                        "quote_path": call.sink_path,
                        "bytes_written_to_disk": call.bytes_written,
                        "compared_codepoint_pairs": 0,
                        "error": call.error,
                    }
                )
            return JSONResponse(
                status_code=200,
                content={"status": "pending", "reason": reason, "items": items},
            )

        items = [
            finalize_call(batch.calls[idx], settings)
            for idx in sorted(batch.calls)
        ]
        if not items:
            return JSONResponse(
                status_code=400,
                content={
                    "status": "stream_error",
                    "error": "tool_calls finish_reason but no tool_call received",
                },
            )
        return JSONResponse(
            status_code=200,
            content={
                "status": "confirmed",
                "finish_reason": batch.finish_reason,
                "items": items,
            },
        )

    @app.get("/health")
    async def health() -> dict:
        return {"status": "ok"}

    @app.get("/")
    async def root() -> dict:
        return {
            "service": "citecheck",
            "endpoints": [
                "GET /health",
                "GET /segments",
                "POST /verify  (raw text/event-stream SSE)",
                "POST /cut?sids=S1,S2  (cut shareable regression SSE; alias /extract)",
            ],
        }

    @app.get("/segments")
    async def list_segments() -> dict:
        ensure_dirs()
        root = settings.textbook_dir
        sids = sorted(p.stem for p in root.glob("*.txt")) if root.is_dir() else []
        return {"segments": sids}

    @app.post("/verify")
    async def verify(request: Request) -> JSONResponse:
        return await process_stream(request, settings)

    def sids_from_request(request: Request) -> frozenset[str]:
        """从 query（sids/sid/segments，逗号或重复参数）与请求头解析名单。"""
        raw: list[str] = []
        for key in (
            "sids",
            "sid",
            "share_sids",
            "share-sids",
            "sid_list",
            "segments",
        ):
            raw.extend(request.query_params.getlist(key))
        for header_name in (
            "x-share-sids",
            "x-shareable-sids",
            "x-sids",
            "x-segments",
        ):
            value = request.headers.get(header_name)
            if value:
                raw.append(value)
        if not raw:
            raise CutRequestError(
                "missing_share_sids",
                "缺少可共享段号名单：请通过 ?sids=S1,S2（或重复 sids 参数、"
                "X-Share-Sids 头、JSON 体的 sids 字段）提供",
            )
        return normalize_share_sids(raw)

    def cut_error_response(exc: CutError | CutRequestError) -> JSONResponse:
        body = {
            "status": "cut_failed",
            "reason": exc.code,
            "error": exc.message,
        }
        details = getattr(exc, "details", None)
        if details:
            body["details"] = details
        return JSONResponse(status_code=exc.status_code, content=body)

    def cut_stream_response(source, plan) -> StreamingResponse:
        def generate():
            try:
                yield from render_cut_sse(source, plan, settings.max_event_bytes)
            finally:
                # SpooledTemporaryFile 关闭即删除假脱机临时文件；BytesIO 无害
                try:
                    source.close()
                except OSError:
                    pass

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Cut-Selected-Calls": str(plan.selected_count),
                "X-Cut-New-Indices": ",".join(str(i) for i in plan.new_index.values()),
            },
        )

    @app.post("/cut", summary="按可共享段号名单裁剪 SSE 回归样本")
    @app.post("/extract", include_in_schema=False)
    async def cut_sample(request: Request):
        """裁剪接口：请求体为现有单 choice cite SSE（可任意字节切分）。

        共享段号名单通过 ``?sids=S1,S2``（也支持重复 ``sids``/``sid``
        参数、``X-Share-Sids`` 头）传入；或 ``application/json`` 信封
        ``{"sids": ["S1"], "sse": "<原始 SSE 文本>"}``。

        成功返回 ``text/event-stream``：仅含参数合法且 sid 在名单内的调用
        （保留 id 与 arguments 原分片、原事件分组与顺序，index 按原序从 0
        连续重编号）以及 tool_calls 结束事件与 [DONE]，可直接 POST 给
        ``/verify``。前置条件不满足时返回 JSON 原因，不返回样本。
        """
        content_type = (
            request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        )

        if content_type == "application/json":
            try:
                envelope = json.loads(await request.body())
            except (ValueError, UnicodeDecodeError) as exc:
                return JSONResponse(
                    status_code=400,
                    content={
                        "status": "cut_failed",
                        "reason": "invalid_json_envelope",
                        "error": f"JSON 请求体不是合法 JSON：{exc}",
                    },
                )
            if not isinstance(envelope, dict):
                return JSONResponse(
                    status_code=400,
                    content={
                        "status": "cut_failed",
                        "reason": "invalid_json_envelope",
                        "error": "JSON 信封必须是对象",
                    },
                )
            sids_value = envelope.get(
                "sids",
                envelope.get(
                    "share_sids",
                    envelope.get(
                        "share-sids",
                        envelope.get(
                            "sid_list",
                            envelope.get(
                                "shareable_sids",
                                envelope.get("segments", envelope.get("allowlist")),
                            ),
                        ),
                    ),
                ),
            )
            try:
                share = normalize_share_sids(sids_value)
            except CutRequestError as exc:
                return cut_error_response(exc)

            sse_text = envelope.get(
                "sse",
                envelope.get(
                    "sse_text",
                    envelope.get(
                        "sse_data",
                        envelope.get(
                            "stream",
                            envelope.get(
                                "data",
                                envelope.get("content", envelope.get("body")),
                            ),
                        ),
                    ),
                ),
            )
            if not isinstance(sse_text, str):
                return JSONResponse(
                    status_code=400,
                    content={
                        "status": "cut_failed",
                        "reason": "missing_sse",
                        "error": "JSON 信封需要字符串字段 sse（原始 SSE 文本）",
                    },
                )

            source = io.BytesIO(sse_text.encode("utf-8"))
            planner = CutPlanner(settings.max_event_bytes)
            try:
                planner.feed(source.getvalue())
                plan = planner.finalize(share)
            except SSEEventTooLarge as exc:
                return JSONResponse(
                    status_code=413,
                    content={
                        "status": "stream_error",
                        "error": f"event_too_large: {exc}",
                    },
                )
            except (CutRequestError, CutError) as exc:
                return cut_error_response(exc)
            return cut_stream_response(source, plan)

        # 原始 SSE 模式：名单来自 query/header
        try:
            share = sids_from_request(request)
        except CutRequestError as exc:
            return cut_error_response(exc)

        # 原始字节假脱机到磁盘：决策趟与导出趟各解析一次，内存中不累积
        # 任何调用的 arguments 片段（每调用跨事件暂存合计为 0 <= 8 KiB）。
        spool = tempfile.SpooledTemporaryFile(max_size=64 * 1024)
        planner = CutPlanner(settings.max_event_bytes)
        try:
            async for chunk in request.stream():
                spool.write(chunk)
                planner.feed(chunk)
            plan = planner.finalize(share)
        except SSEEventTooLarge as exc:
            spool.close()
            return JSONResponse(
                status_code=413,
                content={
                    "status": "stream_error",
                    "error": f"event_too_large: {exc}",
                },
            )
        except (CutRequestError, CutError) as exc:
            spool.close()
            return cut_error_response(exc)

        spool.seek(0)
        return cut_stream_response(spool, plan)

    return app


app = _build_app(get_settings())
