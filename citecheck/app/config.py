"""运行期配置，全部可通过环境变量覆盖。"""
from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    textbook_dir: Path
    quote_dir: Path
    # 单个 SSE 事件（含其全部字节）允许的最大字节数
    max_event_bytes: int = 4 * 1024
    # 单条引文在内存中允许暂存的最大 UTF-8 字节数
    max_quote_buffer_bytes: int = 8 * 1024
    # 逐字符比对时的读盘块大小
    compare_chunk_bytes: int = 4 * 1024


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    textbook_dir = Path(os.environ.get("CITECHECK_TEXTBOOK_DIR", "/data/textbook"))
    quote_dir = Path(os.environ.get("CITECHECK_QUOTE_DIR", "/data/quotes"))
    return Settings(
        textbook_dir=textbook_dir,
        quote_dir=quote_dir,
        max_event_bytes=int(os.environ.get("CITECHECK_MAX_EVENT_BYTES", 4 * 1024)),
        max_quote_buffer_bytes=int(
            os.environ.get("CITECHECK_MAX_QUOTE_BUFFER_BYTES", 8 * 1024)
        ),
    )
