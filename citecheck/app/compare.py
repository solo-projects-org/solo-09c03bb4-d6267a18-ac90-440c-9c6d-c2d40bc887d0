"""逐 Unicode 码点比对引文与教材原文。

以 4 KiB 块从两个文件流式读取，经增量 UTF-8 解码得到码点序列后逐个配对：
首处不符（含一方先结束）返回该处 0 起下标与已比较字符对数；完全一致时
返回长度对数。整个过程不把文件整体载入内存。
"""
from __future__ import annotations

import codecs
from pathlib import Path
from typing import Iterator

from .config import Settings


def _codepoints(path: Path, chunk_size: int) -> Iterator[str]:
    decoder = codecs.getincrementaldecoder("utf-8")()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                tail = decoder.decode(b"", final=True)
                for ch in tail:
                    yield ch
                return
            text = decoder.decode(chunk)
            for ch in text:
                yield ch


def compare_quote(quote_path: Path, segment_path: Path, settings: Settings) -> dict:
    quote_it = _codepoints(quote_path, settings.compare_chunk_bytes)
    text_it = _codepoints(segment_path, settings.compare_chunk_bytes)
    index = 0
    while True:
        q = next(quote_it, None)
        t = next(text_it, None)
        if q is None and t is None:
            return {
                "match": True,
                "first_mismatch_index": None,
                "compared_codepoint_pairs": index,
            }
        if q != t:
            # 一方先结束（None）或该下标码点不同，均在此处判定不符
            return {
                "match": False,
                "first_mismatch_index": index,
                "compared_codepoint_pairs": index + 1,
            }
        index += 1
