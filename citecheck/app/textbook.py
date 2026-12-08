"""本地教材原文按段号检索。

段号仅允许由字母、数字、下划线和短横线组成，对应 textbook 目录下的
``<sid>.txt``（UTF-8、无 BOM）。目录穿越等非法段号一律视为未知。
"""
from __future__ import annotations

import re
from pathlib import Path

_SAFE_SID = re.compile(r"^[A-Za-z0-9_-]+$")


def is_known_sid(sid: str, textbook_dir: Path) -> bool:
    if not isinstance(sid, str) or not _SAFE_SID.match(sid):
        return False
    candidate = (textbook_dir / f"{sid}.txt").resolve()
    root = textbook_dir.resolve()
    try:
        candidate.relative_to(root)
    except ValueError:
        return False
    return candidate.is_file()


def segment_path(sid: str, textbook_dir: Path) -> Path:
    return textbook_dir / f"{sid}.txt"
