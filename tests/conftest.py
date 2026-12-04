from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

from mobility.config import load_config
from mobility.ingestion.base import IngestContext
from mobility.lineage import LineageEmitter
from mobility.state import WatermarkStore
from mobility.storage import LocalStorage


class FakeResponse:
    def __init__(self, status: int = 200, payload: Any = None, content: bytes = b"",
                 headers: dict | None = None, chunks: list[bytes] | None = None):
        self.status_code = status
        self._payload = payload
        self.content = content
        self.headers = headers or {}
        self._chunks = chunks or []
        self.text = str(payload)[:300]

    def json(self):
        return self._payload

    def iter_content(self, chunk_size: int = 1):
        yield from self._chunks

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeHttp:
    """Stands in for HttpClient. `routes` maps a URL substring to a response factory."""

    def __init__(self, handler):
        self.handler = handler
        self.calls: list[tuple[str, str, dict]] = []

    def get_json(self, url, params=None):
        self.calls.append(("GET", url, params or {}))
        return self.handler("GET", url, params or {})

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return self.handler(method, url, kwargs)

    def exists(self, url):
        self.calls.append(("HEAD", url, {}))
        return self.handler("HEAD", url, {})

    def stream(self, url):
        self.calls.append(("STREAM", url, {}))
        return self.handler("STREAM", url, {})


@pytest.fixture
def make_ctx(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.delenv("OPENLINEAGE_URL", raising=False)

    def _make(handler, now: datetime, lineage_file: str | None = None) -> IngestContext:
        storage = LocalStorage(tmp_path / "lake")
        return IngestContext(
            config=load_config(),
            storage=storage,
            state=WatermarkStore(storage),
            http=FakeHttp(handler),  # type: ignore[arg-type]
            lineage=LineageEmitter(url="", file_path=lineage_file or ""),
            run_id="test_run",
            now=now,
        )

    return _make
