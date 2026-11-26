import pytest
import requests

import function_app
from tests.helpers import FakeContainer, make_feed


def test_collect_once_saves_one_blob(monkeypatch):
    payload = make_feed(timestamp=42, entities=3)
    monkeypatch.setattr(function_app, "fetch_feed", lambda url, session=None: payload)
    container = FakeContainer()
    result = function_app.collect_once(container, None, "http://example.invalid")
    assert result["entity_count"] == 3
    assert result["header_timestamp"] == 42
    assert container.blobs[result["path"]]["data"] == payload


def test_collect_once_retries_once_then_succeeds(monkeypatch):
    payload = make_feed()
    calls = {"n": 0}

    def flaky(url, session=None):
        calls["n"] += 1
        if calls["n"] == 1:
            raise requests.ConnectionError("blip")
        return payload

    monkeypatch.setattr(function_app, "fetch_feed", flaky)
    monkeypatch.setattr(function_app.time, "sleep", lambda s: None)
    result = function_app.collect_once(FakeContainer(), None, "http://example.invalid")
    assert calls["n"] == 2
    assert result["bytes"] == len(payload)


def test_collect_once_raises_after_all_attempts_fail(monkeypatch):
    def always_fails(url, session=None):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(function_app, "fetch_feed", always_fails)
    monkeypatch.setattr(function_app.time, "sleep", lambda s: None)
    container = FakeContainer()
    with pytest.raises(requests.ConnectionError):
        function_app.collect_once(container, None, "http://example.invalid")
    assert container.blobs == {}


def test_run_static_archive_reports_failed_sources(monkeypatch):
    results = {
        "subway": "static_gtfs/source=subway/dt=2026-11-26/aa.zip",
        "subway-supplemented": RuntimeError("download failed"),
    }
    monkeypatch.setattr(function_app, "archive_all", lambda container: results)
    assert function_app.run_static_archive(FakeContainer()) == ["subway-supplemented"]


def test_run_static_archive_returns_nothing_failed_when_unchanged(monkeypatch):
    monkeypatch.setattr(
        function_app, "archive_all", lambda container: {"subway": None, "subway-supplemented": None}
    )
    assert function_app.run_static_archive(FakeContainer()) == []
