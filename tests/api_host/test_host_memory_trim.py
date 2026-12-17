#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The API host releases memory only after real requests, once idle, and when it grew: the
server's health checks never wake it.
"""

import asyncio

from meerschaum.api.host import _app


def _request(middleware, path: str) -> None:
    async def _noop(scope, receive, send):
        return None

    middleware.app = _noop
    asyncio.run(middleware({'type': 'http', 'path': path}, None, None))


def test_health_checks_are_not_activity(monkeypatch):
    trims = []
    monkeypatch.setattr(_app, '_trim_host_memory', lambda: trims.append(1))
    monkeypatch.setattr(_app, '_rss_bytes', lambda: 0)
    middleware = _app._HostMemoryMiddleware(None, idle_seconds=0.0)
    for path in ('/_mrsm/host/health', '/healthcheck', '/_mrsm/host/proof'):
        _request(middleware, path)
    assert not middleware.maybe_trim()
    assert trims == []


def test_trims_only_after_growth(monkeypatch):
    trims = []
    rss = {'now': 100 * 1024 * 1024}
    monkeypatch.setattr(_app, '_trim_host_memory', lambda: trims.append(1))
    monkeypatch.setattr(_app, '_rss_bytes', lambda: rss['now'])
    middleware = _app._HostMemoryMiddleware(None, idle_seconds=0.0)

    _request(middleware, '/dash/')
    rss['now'] += 1024 * 1024
    assert not middleware.maybe_trim()

    _request(middleware, '/dash/')
    rss['now'] += _app._HOST_TRIM_GROWTH_BYTES
    assert middleware.maybe_trim()
    assert trims == [1]
    assert not middleware.maybe_trim()


def test_waits_for_the_idle_window(monkeypatch):
    monkeypatch.setattr(_app, '_trim_host_memory', lambda: None)
    monkeypatch.setattr(_app, '_rss_bytes', lambda: None)
    middleware = _app._HostMemoryMiddleware(None, idle_seconds=3600.0)
    _request(middleware, '/dash/')
    assert not middleware.maybe_trim()
    assert _app._HostMemoryMiddleware(None).idle_seconds == _app._HOST_IDLE_TRIM_SECONDS


def test_never_trims_while_a_request_or_websocket_is_open(monkeypatch):
    trims = []
    rss = {'now': 100 * 1024 * 1024}
    monkeypatch.setattr(_app, '_trim_host_memory', lambda: trims.append(1))
    monkeypatch.setattr(_app, '_rss_bytes', lambda: rss['now'])
    middleware = _app._HostMemoryMiddleware(None, idle_seconds=0.0)

    async def _scenario(scope_type: str) -> None:
        entered, release = asyncio.Event(), asyncio.Event()

        async def _long(scope, receive, send):
            entered.set()
            await release.wait()

        middleware.app = _long
        task = asyncio.create_task(middleware({'type': scope_type, 'path': '/dash/'}, None, None))
        await entered.wait()
        rss['now'] += 2 * _app._HOST_TRIM_GROWTH_BYTES
        assert not middleware.maybe_trim(), scope_type
        assert middleware._baseline == rss['now'] - 2 * _app._HOST_TRIM_GROWTH_BYTES
        release.set()
        await task
        assert middleware.maybe_trim(), scope_type

    asyncio.run(_scenario('http'))
    asyncio.run(_scenario('websocket'))
    assert trims == [1, 1]


def test_the_idle_window_is_a_declared_default():
    from meerschaum.config._default import default_config
    assert default_config['api']['host']['idle_trim_seconds'] == _app._HOST_IDLE_TRIM_SECONDS
