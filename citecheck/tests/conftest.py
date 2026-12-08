"""pytest 公共夹具：隔离的数据目录 + ASGI 测试应用。"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.config import Settings  # noqa: E402
from app.main import _build_app  # noqa: E402


@pytest.fixture()
def env(tmp_path: Path):
    textbook = tmp_path / "textbook"
    quotes = tmp_path / "quotes"
    textbook.mkdir()
    quotes.mkdir()
    (textbook / "S1.txt").write_text(
        "学而时习之，不亦说乎？有朋自远方来，不亦乐乎？人不知而不愠，不亦君子乎？\n",
        encoding="utf-8",
    )
    (textbook / "S2.txt").write_text(
        "大学之道，在明明德，在亲民，在止于至善。", encoding="utf-8"
    )
    settings = Settings(
        textbook_dir=textbook,
        quote_dir=quotes,
        max_event_bytes=4 * 1024,
        max_quote_buffer_bytes=8 * 1024,
    )
    app = _build_app(settings)
    return {"settings": settings, "client": TestClient(app), "quotes": quotes}
