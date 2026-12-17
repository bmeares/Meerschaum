#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Build and serve the API host's FastAPI app (§7.3).
"""

from __future__ import annotations

import contextlib
import os
import sys
import threading
import traceback

from meerschaum.utils.typing import Any, Dict, List, Optional

_built: Dict[str, Any] = {'app': None}


def _require_host_mode() -> None:
    from meerschaum.api.host import is_host_mode, HOST_ENV
    if not is_host_mode():
        raise RuntimeError(
            f"The API host requires `{HOST_ENV}=1` before `meerschaum.api` is imported."
        )
    import meerschaum.api as api
    if not getattr(api, '_host_mode', False):
        raise RuntimeError(
            "`meerschaum.api` was imported before host mode was set; "
            "start the host with `python -m meerschaum.api.host`."
        )


@contextlib.contextmanager
def _keep_venv_order():
    """
    Leave `sys.path` (and the venv activation order) as they were when the block ends.

    Building the console imports its packages through the `mrsm` venv, which moves that venv ahead
    of the plugins' venvs that `run_api_plugins()` activated. v4's (and rc1's) order, which an
    `@api_plugin` route sees when it runs, is the plugin venvs, the base interpreter, then `mrsm`:
    a package that a plugin pins in its own venv must keep winning over the shared one.
    """
    from meerschaum.utils import venv as _venv
    saved_path = list(sys.path)
    saved_order = list(_venv.active_venvs_order)
    try:
        yield
    finally:
        with _venv.LOCKS['active_venvs']:
            present = set(sys.path)
            previous = set(saved_path)
            sys.path[:] = (
                [path for path in saved_path if path in present]
                + [path for path in sys.path if path not in previous]
            )
            _venv.active_venvs_order[:] = saved_order


def plugin_name_of(module_name: Optional[str]) -> Optional[str]:
    """
    Return the plugin name for a registry key (`plugins.foo` or `foo`), as `meerschaum.api` does.
    """
    if not module_name:
        return module_name
    if module_name.startswith('plugins.'):
        return module_name.split('.')[1]
    return module_name


def run_api_plugins(app, debug: bool = False) -> List[str]:
    """
    Run every `@api_plugin` function against `app` in plugin order, inside each plugin's venv.
    A failing function is reported and skipped, as in v4.

    Returns
    -------
    The names of the plugins whose functions ran.
    """
    import meerschaum as mrsm
    from meerschaum.plugins import _api_plugins
    from meerschaum.utils.warnings import warn

    ran = []
    for module_name, functions in list(_api_plugins.items()):
        plugin_name = plugin_name_of(module_name)
        plugin = mrsm.Plugin(plugin_name) if plugin_name else None
        if plugin is not None:
            plugin.activate_venv(debug=debug)
        for function in functions:
            try:
                function(app)
            except Exception as e:
                traceback.print_exc()
                warn(
                    f"Failed to load API plugin '{plugin}' "
                    + f"when executing function '{function.__name__}' with exception:\n{e}",
                    stack=False,
                )
        if plugin_name:
            ran.append(plugin_name)
    return ran


def probe_plugin_cache() -> Optional[threading.Thread]:
    """
    When a plugin uses `meerschaum.utils.cache`, ask its Valkey connector (`api:cache:connector`)
    in the background, so that the console warns once at startup when it does not answer.
    """
    if 'meerschaum.utils.cache' not in sys.modules:
        return None

    def _probe():
        try:
            from meerschaum.utils.cache import probe
            probe()
        except Exception:
            pass

    thread = threading.Thread(target=_probe, name='mrsm-cache-probe', daemon=True)
    thread.start()
    return thread


HOST_PLUGINS_ENV: str = 'MRSM_API_HOST_PLUGINS'
#: How long the host must be idle before it releases memory (`api:host:idle_trim_seconds`).
_HOST_IDLE_TRIM_SECONDS: float = 180.0
#: How much the resident set must have grown since the last release for another one.
_HOST_TRIM_GROWTH_BYTES: int = 32 * 1024 * 1024
_HOST_THREAD_LIMIT: int = 8
#: The server's own checks: they neither count as activity nor make memory worth releasing.
_PROBE_PATHS: frozenset = frozenset({'/_mrsm/host/health', '/_mrsm/host/proof', '/healthcheck'})


def _load_host_plugins(debug: bool = False) -> None:
    """
    Import plugins for the API host. When the Rust server supplies `MRSM_API_HOST_PLUGINS`
    from the fingerprinted manifest (only plugins with `@api_plugin`, `@dash_plugin`,
    `@web_page`, or Python MCP tools), import just those plugins so sync/ETL-only plugins
    never bloat the host's memory. When the variable is unset, load all plugins as before.
    """
    allow = os.environ.get(HOST_PLUGINS_ENV, None)
    if allow is None:
        from meerschaum.plugins import load_plugins as _load_plugins
        _load_plugins(skip_if_loaded=True, debug=debug)
        return
    names = [name.strip() for name in allow.split(',') if name.strip()]
    if not names:
        return
    import meerschaum as mrsm
    from meerschaum.plugins import import_plugins, plugin_import_guard
    from meerschaum.utils.packages import get_modules_from_package
    from meerschaum.utils.venv import Venv
    from meerschaum.utils.warnings import warn
    with plugin_import_guard():
        for name in names:
            try:
                module = import_plugins(name)
                if module is not None and hasattr(module, '__path__'):
                    ### Submodules share the plugin's venv (as `import_plugins` does): never one per file.
                    with Venv(mrsm.Plugin(name), init_if_not_exists=False):
                        get_modules_from_package(module, recursive=True)
            except Exception as e:
                traceback.print_exc()
                warn(f"Failed to load API host plugin '{name}':\n{e}", stack=False)


def _trim_host_memory() -> None:
    """Reclaim Python cycles, unused Arrow pool buffers, and glibc arenas."""
    try:
        from meerschaum.worker._server import release_memory
        release_memory()
    except Exception:
        pass


def _rss_bytes() -> Optional[int]:
    """This process's resident set size (`None` where `/proc` is unavailable)."""
    try:
        with open('/proc/self/statm', 'rb') as statm:
            return int(statm.read().split()[1]) * os.sysconf('SC_PAGE_SIZE')
    except Exception:
        return None


def _idle_trim_seconds() -> float:
    """`api:host:idle_trim_seconds`, else `_HOST_IDLE_TRIM_SECONDS`."""
    try:
        from meerschaum.config import get_config
        seconds = float(get_config('api', 'host', 'idle_trim_seconds', warn=False))
    except Exception:
        return _HOST_IDLE_TRIM_SECONDS
    return seconds if seconds > 0 else _HOST_IDLE_TRIM_SECONDS


class _HostMemoryMiddleware:
    """
    Tune the AnyIO worker thread limiter on startup and release unused memory once the host
    has been idle for `api:host:idle_trim_seconds` after handling requests, when its resident set
    grew by `_HOST_TRIM_GROWTH_BYTES` since the last release. The server's health checks
    (`_PROBE_PATHS`) are not activity.
    """

    def __init__(self, app, idle_seconds: Optional[float] = None):
        import time
        self.app = app
        self.idle_seconds = idle_seconds if idle_seconds is not None else _idle_trim_seconds()
        ### Guards `_in_flight`, `_dirty`, `_last_activity` and `_baseline`: a trim never runs
        ### while a request or WebSocket is open.
        self._lock = threading.Lock()
        self._in_flight = 0
        self._last_activity = time.monotonic()
        self._dirty = False
        self._baseline = _rss_bytes()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def _begin(self) -> None:
        import time
        with self._lock:
            self._in_flight += 1
            self._dirty = True
            self._last_activity = time.monotonic()

    def _end(self) -> None:
        import time
        with self._lock:
            self._in_flight -= 1
            self._last_activity = time.monotonic()

    def maybe_trim(self) -> bool:
        """
        Release memory if the host is idle with nothing in flight, was used, and grew enough.
        Returns whether it did.
        """
        import time
        with self._lock:
            if (
                self._in_flight
                or not self._dirty
                or (time.monotonic() - self._last_activity) < self.idle_seconds
            ):
                return False
            rss = _rss_bytes()
            self._dirty = False
            if (
                rss is not None
                and self._baseline is not None
                and rss - self._baseline < _HOST_TRIM_GROWTH_BYTES
            ):
                return False
            _trim_host_memory()
            self._baseline = _rss_bytes()
            return True

    def _start_trimmer(self) -> None:
        if self._thread is not None:
            return

        def _loop() -> None:
            while not self._stop.wait(min(15.0, self.idle_seconds)):
                self.maybe_trim()

        self._thread = threading.Thread(
            target=_loop,
            name='mrsm-host-mem-trim',
            daemon=True,
        )
        self._thread.start()

    async def __call__(self, scope, receive, send):
        scope_type = scope.get('type')
        if scope_type == 'lifespan':
            try:
                import anyio.to_thread
                limiter = anyio.to_thread.current_default_thread_limiter()
                if limiter.total_tokens > _HOST_THREAD_LIMIT:
                    limiter.total_tokens = _HOST_THREAD_LIMIT
            except Exception:
                pass
            self._start_trimmer()
            try:
                await self.app(scope, receive, send)
            finally:
                self._stop.set()
            return
        if scope_type in ('http', 'websocket') and scope.get('path') not in _PROBE_PATHS:
            self._begin()
            try:
                await self.app(scope, receive, send)
            finally:
                self._end()
            return
        await self.app(scope, receive, send)


def build_app(load_plugins: bool = True, debug: bool = False, *, supervised: bool = True):
    """
    Build the host app once: install the user loader, import the plugins, run the API plugins,
    mount the web console (the one Dash app, with the plugins' pages) and add the internal routes.
    """
    if _built['app'] is not None:
        return _built['app']

    _require_host_mode()
    from meerschaum.api.host import dash_enabled
    from meerschaum.api import app
    from meerschaum.api.host._auth import install_user_loader
    from meerschaum.api.host import dash as host_dash
    from meerschaum.api.host import _internal

    install_user_loader()

    if load_plugins:
        _load_host_plugins(debug=debug)

    ### The internal routes come first so a plugin cannot shadow them.
    _internal.register(app)
    run_api_plugins(app, debug=debug)
    probe_plugin_cache()
    ### PARITY: v4's `--no-dash` serves no console and no plugin pages (no Dash app is mounted).
    if dash_enabled():
        with _keep_venv_order():
            if host_dash.mount_console(app, debug=debug, supervised=supervised):
                host_dash.mount_page_contract_routes(app, debug=debug)
                host_dash.mount_native_page_routes(app)

    ### The requests of an isolated team's members look up only the team's connectors (5.1).
    from meerschaum._internal.team_scope import install_thread_propagation
    from meerschaum.api.host._team_scope import TeamScopeMiddleware
    install_thread_propagation()
    app.add_middleware(TeamScopeMiddleware)

    _built['app'] = app
    _trim_host_memory()
    return app


def _import_uvicorn():
    """
    Import uvicorn, or raise an `ImportError` naming the extra that provides it.
    """
    from meerschaum.utils.packages import attempt_import
    uvicorn = attempt_import('uvicorn', lazy=False, check_update=False)
    if uvicorn is None:
        raise ImportError(
            "The API host needs uvicorn: install the `api` extra "
            "(`pip install \"meerschaum[api]\"`), or unset `MRSM_NO_AUTO_INSTALL` "
            "so that Meerschaum installs it into its `mrsm` virtual environment."
        )
    return uvicorn


class ProxyTokenMiddleware:
    """
    A pure ASGI middleware answering `403` (HTTP) or closing the connection (websocket) unless the
    request carries `X-Mrsm-Host-Proxy-Token` equal to `token`. Any local process of the server's
    operating-system user can connect to a TCP port or to the host's Unix socket; the token
    (known to the Rust server that started the host) is what makes the host reachable only
    through the proxy.
    """

    def __init__(self, app, token: str):
        self.app = app
        self.token = token.encode('utf-8')

    def _authorized(self, scope) -> bool:
        import hmac
        from meerschaum.api.host import PROXY_TOKEN_HEADER
        for name, value in scope.get('headers', []):
            if name.decode('latin-1').lower() == PROXY_TOKEN_HEADER:
                return hmac.compare_digest(bytes(value), self.token)
        return False

    async def _prove(self, scope, send) -> None:
        """
        Answer the proxy's identity check (`GET /_mrsm/host/proof?nonce=...`): the HMAC-SHA256 of
        the nonce keyed with the token, which only this host and the Rust server know. A local
        process that grabbed the port in the window between the proxy choosing it and this host
        binding it cannot answer, so the proxy never forwards a request (or a token) to it.
        """
        import hashlib
        import hmac
        from urllib.parse import parse_qs
        query = parse_qs(scope.get('query_string', b'').decode('latin-1'))
        nonce = (query.get('nonce') or [''])[0]
        body = hmac.new(self.token, nonce.encode('utf-8'), hashlib.sha256).hexdigest().encode('ascii')
        await send({
            'type': 'http.response.start',
            'status': 200,
            'headers': [
                (b'content-type', b'text/plain'),
                (b'content-length', str(len(body)).encode('ascii')),
            ],
        })
        await send({'type': 'http.response.body', 'body': body})

    async def __call__(self, scope, receive, send):
        if scope['type'] == 'http' and scope.get('path') == '/_mrsm/host/proof':
            await self._prove(scope, send)
            return
        if scope['type'] in ('http', 'websocket') and not self._authorized(scope):
            if scope['type'] == 'websocket':
                await send({'type': 'websocket.close', 'code': 1008})
                return
            body = b'{"detail":"Forbidden."}'
            await send({
                'type': 'http.response.start',
                'status': 403,
                'headers': [
                    (b'content-type', b'application/json'),
                    (b'content-length', str(len(body)).encode('ascii')),
                ],
            })
            await send({'type': 'http.response.body', 'body': body})
            return
        await self.app(scope, receive, send)


#: How long the host may take to shut down after its server is gone before it exits outright.
PARENT_GONE_GRACE_SECONDS: float = 10.0


def _read_parent_pipe(fd: int) -> bytes:
    """Wait for bytes or closure on the parent pipe while the host imports native modules."""
    if sys.platform != 'win32':
        return os.read(fd, 4096)
    import _winapi
    import msvcrt
    import time

    # A blocking CRT read holds stdin's descriptor lock while a native module may need it
    # during initialization. Only read from the Windows handle when the parent supplied data.
    handle = msvcrt.get_osfhandle(fd)
    while True:
        available, _ = _winapi.PeekNamedPipe(handle)
        if available:
            data, _ = _winapi.ReadFile(handle, min(available, 4096))
            return data
        time.sleep(0.25)


def exit_with_parent() -> Optional[threading.Thread]:
    """
    When the Rust server started this host (`MRSM_API_HOST_PARENT_PIPE=1`), watch stdin, whose
    write end the server holds: end of file means the server is gone (killed without stopping
    the host), so shut down (SIGTERM to this process, which uvicorn handles), and exit outright
    if that takes longer than `PARENT_GONE_GRACE_SECONDS`. Return the watcher thread, or `None`.
    """
    from meerschaum.api.host import PARENT_PIPE_ENV
    if os.environ.get(PARENT_PIPE_ENV) != '1':
        return None

    def _watch() -> None:
        import signal
        import time
        try:
            fd = sys.stdin.fileno() if sys.stdin is not None else 0
        except (AttributeError, OSError, ValueError):
            fd = 0
        while True:
            try:
                chunk = _read_parent_pipe(fd)
            except InterruptedError:
                continue
            except OSError:
                break
            if not chunk:
                break
        try:
            os.kill(os.getpid(), signal.SIGTERM)
        except Exception:
            os._exit(1)
        time.sleep(PARENT_GONE_GRACE_SECONDS)
        os._exit(1)

    thread = threading.Thread(target=_watch, name='mrsm-host-parent-watch', daemon=True)
    thread.start()
    return thread


def take_proxy_token() -> str:
    """
    Return the per-start token the Rust server gave this host (`MRSM_API_HOST_PROXY_TOKEN`), and
    remove it from this process's environment before any plugin is imported, so nothing this
    host starts (a job, a subprocess of a plugin) inherits it.
    """
    from meerschaum.api.host import PROXY_TOKEN_ENV
    return os.environ.pop(PROXY_TOKEN_ENV, '') or ''


def run_tcp(host: str, port: int, debug: bool = False) -> None:
    """
    Serve the host app with uvicorn on a TCP port (the Windows transport); see
    `ProxyTokenMiddleware`.
    """
    from meerschaum.api.host import PROXY_TOKEN_ENV
    from meerschaum.utils.venv import Venv
    token = take_proxy_token()
    exit_with_parent()
    with Venv('mrsm', debug=debug):
        uvicorn = _import_uvicorn()
        app = build_app(debug=debug)
        if not token:
            # Any local process can connect to a TCP port: never serve one without the token.
            raise SystemExit(
                f"The API host on a TCP port needs `{PROXY_TOKEN_ENV}` (the per-start token "
                "the Meerschaum server sets); refusing to serve it unauthenticated."
            )
        served = _HostMemoryMiddleware(ProxyTokenMiddleware(app, token))
        uvicorn.run(
            served,
            host=host,
            port=port,
            log_level=('debug' if debug else 'warning'),
            proxy_headers=False,
            lifespan='on',
        )


def run(socket_path: str, debug: bool = False) -> None:
    """
    Serve the host app with uvicorn on a Unix socket.

    As in v4, the whole run happens inside the `mrsm` virtual environment: uvicorn, FastAPI and
    Starlette import modules lazily (`h11`, `python_multipart`, ...) long after `attempt_import()`
    has returned, so the environment holding them must stay on `sys.path` until the server stops.
    """
    from meerschaum.utils.venv import Venv
    ### 5.1: a host the Rust server started requires its per-start token on the Unix socket too:
    ### another process of the same operating-system user (an isolated team's code on a kernel
    ### that does not restrict connecting to pathname Unix sockets) that connects is refused.
    token = take_proxy_token()
    exit_with_parent()
    with Venv('mrsm', debug=debug):
        uvicorn = _import_uvicorn()
        app = build_app(debug=debug)
        served = _HostMemoryMiddleware(ProxyTokenMiddleware(app, token) if token else app)
        if os.path.exists(socket_path):
            os.remove(socket_path)
        os.makedirs(os.path.dirname(os.path.abspath(socket_path)), exist_ok=True)
        uvicorn.run(
            served,
            uds=socket_path,
            log_level=('debug' if debug else 'warning'),
            proxy_headers=False,
            ### Websockets and lifespan events behave as under `start api`.
            lifespan='on',
        )
