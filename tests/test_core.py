import json
import logging

import pytest
import requests

from mobility.config import load_config, substitute_env
from mobility.http_client import HttpClient, HttpError, backoff_delay
from mobility.logging_utils import JsonFormatter, kv, run_context
from mobility.state import WatermarkStore
from mobility.storage import LocalStorage, S3Storage, get_storage
from tests.conftest import FakeResponse


# ---------------------------------------------------------------- config
def test_env_substitution(monkeypatch):
    monkeypatch.setenv("FOO", "bar")
    monkeypatch.delenv("MISSING", raising=False)
    assert substitute_env({"a": "${FOO}/x", "b": ["${MISSING:-dflt}"], "c": 3}) == {
        "a": "bar/x", "b": ["dflt"], "c": 3}
    with pytest.raises(KeyError):
        substitute_env("${MISSING}")


def test_packaged_config_loads(monkeypatch):
    monkeypatch.setenv("LAKE_ROOT", "s3://bucket/lake")
    monkeypatch.delenv("MOBILITY_CATALOG", raising=False)
    cfg = load_config()
    assert cfg.lake_root == "s3://bucket/lake"
    assert cfg.catalog is None
    assert cfg.source("tlc_trips")["services"] == ["yellow"]
    with pytest.raises(KeyError):
        cfg.source("nope")


# ---------------------------------------------------------------- storage / state
def test_local_storage_roundtrip(tmp_path):
    s = LocalStorage(tmp_path)
    s.write_text("a/b/c.json", "{}")
    assert s.exists("a/b/c.json")
    assert s.read_text("a/b/c.json") == "{}"
    assert s.upload_stream("a/big.bin", [b"12", b"345"]) == 5
    assert s.list_keys("a") == ["a/b/c.json", "a/big.bin"]
    assert not list(tmp_path.rglob(".tmp-*")), "temp files must be cleaned up"


def test_local_storage_rejects_path_escape(tmp_path):
    with pytest.raises(ValueError):
        LocalStorage(tmp_path / "lake").write_text("../outside.txt", "x")


def test_get_storage_dispatch(tmp_path):
    s3 = get_storage("s3://my-bucket/prefix")
    assert isinstance(s3, S3Storage) and s3.uri("raw/x") == "s3://my-bucket/prefix/raw/x"
    assert isinstance(get_storage(str(tmp_path)), LocalStorage)


def test_watermark_store(tmp_path):
    store = WatermarkStore(LocalStorage(tmp_path))
    assert store.get("src", "2024-01-01") == "2024-01-01"
    store.set("src", "2024-02-01", records=10)
    assert store.get("src") == "2024-02-01"


# ---------------------------------------------------------------- http
class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.headers = {}
        self.calls = 0

    def request(self, method, url, **kwargs):
        self.calls += 1
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


def _client(responses, **kw):
    sleeps = []
    session = _Session(responses)
    return HttpClient(session, sleep=sleeps.append, **kw), session, sleeps


def test_http_retries_then_succeeds():
    client, session, sleeps = _client(
        [requests.ConnectionError("boom"), FakeResponse(503),
         FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(200, payload=[1])])
    assert client.get_json("https://x") == [1]
    assert session.calls == 4
    assert sleeps[2] == 7.0  # Retry-After honoured


def test_http_fails_fast_on_client_error():
    client, session, _ = _client([FakeResponse(400)])
    with pytest.raises(HttpError) as err:
        client.get_json("https://x")
    assert err.value.status == 400 and session.calls == 1


def test_http_gives_up_after_max_attempts():
    client, session, sleeps = _client([FakeResponse(500)] * 3, max_attempts=3)
    with pytest.raises(HttpError):
        client.get_json("https://x")
    assert session.calls == 3 and len(sleeps) == 2


def test_http_exists_maps_403_to_false():
    client, _, _ = _client([FakeResponse(403)])
    assert client.exists("https://cdn/missing.parquet") is False


def test_backoff_is_exponential_and_capped():
    assert backoff_delay(1, 1, 60, rand=lambda: 1.0) == 1
    assert backoff_delay(4, 1, 60, rand=lambda: 1.0) == 8
    assert backoff_delay(10, 1, 60, rand=lambda: 1.0) == 60
    assert backoff_delay(4, 1, 60, rand=lambda: 0.0) == 4  # jitter floor = 50%


# ---------------------------------------------------------------- logging
def test_json_log_line_carries_run_id_and_fields():
    record = logging.LogRecord("t", logging.INFO, __file__, 1, "loaded", None, None)
    record.fields = kv(rows=5)["fields"]
    with run_context("run_42"):
        line = json.loads(JsonFormatter().format(record))
    assert line["msg"] == "loaded" and line["rows"] == 5 and line["run_id"] == "run_42"
