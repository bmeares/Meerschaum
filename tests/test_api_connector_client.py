"""API connector construction, process boundaries, client reuse and login caching."""

from __future__ import annotations

import os
import sys
import json
import pathlib
import subprocess
import tempfile

import pytest

import meerschaum as mrsm
from meerschaum.connectors.api import APIConnector

from tests._api_connector import REPO, _connector, _recording, _run_child, _scratch


def test_base_path_imports_no_http_client():
    """`import meerschaum`, building the connectors and the key helpers import no HTTP library (D20)."""
    code = (
        "import sys\n"
        "import meerschaum as mrsm\n"
        "from meerschaum.connectors.api import APIConnector\n"
        "from meerschaum.connectors.valkey import ValkeyConnector\n"
        "c = APIConnector('w16s', host='localhost', port=1, username='u', password='p')\n"
        "assert c.URI and c.url and c.login_scheme == 'password'\n"
        "v = ValkeyConnector('w16s', host='localhost', port=1)\n"
        "assert v.URI and v.quote_table('a b')\n"
        "banned = ('requests', 'httpx', 'urllib3', 'redis', 'valkey', 'psutil', 'websockets')\n"
        "print(sorted(m for m in banned if m in sys.modules))\n"
    )
    root = tempfile.mkdtemp(prefix='mrsm-w16s-imp-', dir=_scratch())
    env = {
        key: val for key, val in os.environ.items()
        if not key.startswith('MRSM_') and key not in ('TMUX', 'TMUX_PANE')
    }
    env.update({
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': root,
        'MRSM_PLUGINS_DIR': str(pathlib.Path(root) / 'plugins'),
        'MRSM_NO_AUTO_INSTALL': '1',
    })
    result = subprocess.run(
        [sys.executable, '-c', code], env=env, cwd=root,
        capture_output=True, text=True, timeout=120,
    )
    assert result.returncode == 0, result.stderr[-3000:]
    assert result.stdout.strip().splitlines()[-1] == '[]', result.stdout


@pytest.mark.parametrize('uri, ref', list(zip([
    'http://localhost:8989',
    'https://User:p%40ss@Example.com:8443',
    'http://alice@10.0.0.5',
], _recording('uris'), strict=True)))
def test_from_uri_and_properties_match_v4(uri, ref):
    params = APIConnector.from_uri(uri, as_dict=True)
    conn = APIConnector.from_uri(uri)
    assert params == ref['params']
    assert (conn.url, conn.URI, conn.login_scheme, conn.label) == (
        ref['url'], ref['URI'], ref['scheme'], ref['label'],
    )


def test_unreachable_server_raises_like_requests_and_warns(capsys):
    conn = _connector('w16s_down', host='127.0.0.1', port=1, protocol='http')
    pipe = mrsm.Pipe('w16s', 'down', instance=conn)
    with pytest.raises(ConnectionError):
        conn.pipe_exists(pipe)
    assert conn.test_connection() is False
    assert conn.get_chaining_status() is None
    assert conn.get_mrsm_version() is None
    # A read of an unreachable instance raises (v4 warned and returned `None`);
    # `silent=True` on the pipe keeps v4's results.
    with pytest.raises(ConnectionError):
        conn.get_pipe_data(pipe)
    assert pipe.get_data(silent=True) is None
    assert pipe.get_rowcount(silent=True) == 0
    assert pipe.get_sync_time(silent=True) is None


def test_the_client_is_rebuilt_after_a_fork():
    """The fork happens in a child interpreter (this one runs threads: forking it is unsafe)."""
    code = (
        "import os, warnings\n"
        "warnings.simplefilter('ignore')\n"
        "import meerschaum as mrsm\n"
        "conn = mrsm.get_connector('api', 'w16s_fork', host='127.0.0.1', port=1, protocol='http')\n"
        "parent = conn._rust_client()\n"
        "assert conn._rust_client() is parent\n"
        "pid = os.fork()\n"
        "if pid == 0:\n"
        "    status = 1\n"
        "    try:\n"
        "        child = conn._rust_client()\n"
        "        try:\n"
        "            conn.get('/version')\n"
        "        except ConnectionError:\n"
        "            status = 0 if child is not parent else 2\n"
        "    finally:\n"
        "        os._exit(status)\n"
        "_, wait_status = os.waitpid(pid, 0)\n"
        "assert os.waitstatus_to_exitcode(wait_status) == 0, wait_status\n"
        "assert conn._rust_client() is parent\n"
        "print('FORK-OK')\n"
    )
    result = _run_child(code)
    assert 'FORK-OK' in result.stdout, result.stderr[-3000:]


def test_a_connector_can_be_copied_and_pickled():
    import copy
    import pickle
    conn = _connector('w16s_copy', host='127.0.0.1', port=1, protocol='http')
    conn._rust_client()
    assert copy.deepcopy(conn).url == conn.url
    assert pickle.loads(pickle.dumps(conn)).URI == conn.URI


@pytest.fixture
def fake_api():
    """
    A loopback server which counts `POST /login` requests and answers the few pipe routes a
    read needs. `state['reject']` makes every login a 401.
    """
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from urllib.parse import urlparse

    state = {'logins': 0, 'reject': False, 'requests': [], 'last_login': {}}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            length = int(self.headers.get('Content-Length') or 0)
            body = self.rfile.read(length)
            if urlparse(self.path).path.endswith('/login'):
                state['logins'] += 1
                from urllib.parse import parse_qs
                form = parse_qs(body.decode())
                state['last_login'] = {k: v[0] for k, v in form.items()}
                if state['reject']:
                    return self._send(401, {'detail': 'Invalid credentials'})
                return self._send(200, {
                    'access_token': 'token', 'token_type': 'bearer',
                    'expires': '2099-01-01T00:00:00.000000',
                })
            self._send(404, {'detail': 'no'})

        def do_GET(self):
            path = urlparse(self.path).path
            state['requests'].append(path)
            if path.endswith('/exists'):
                return self._send(200, True)
            if path.endswith('/rowcount'):
                return self._send(200, 3)
            if path.endswith('/sync_time'):
                return self._send(200, None)
            if path.endswith('/attributes'):
                return self._send(200, {'parameters': {'columns': {'datetime': 'dt'}}})
            if path.endswith('/columns/types'):
                return self._send(200, {'dt': 'TIMESTAMP', 'v': 'BIGINT'})
            self._send(404, {'detail': 'no'})

    server = HTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state['port'] = server.server_address[1]
    yield state
    server.shutdown()
    server.server_close()


def _native_reads(pipe):
    return [pipe.get_rowcount(), pipe.get_sync_time(), pipe.exists(), pipe.get_rowcount()]


def test_native_calls_log_in_once_per_process(fake_api):
    conn = _connector(
        'w16s_login_once', host='127.0.0.1', port=fake_api['port'], protocol='http',
        username='u', password='p',
    )
    pipe = mrsm.Pipe('w16s', 'login_once', instance=conn, cache=False)
    for _ in range(3):
        assert pipe.get_rowcount() == 3
        pipe.get_sync_time()
        pipe.exists()
    assert fake_api['logins'] == 1, fake_api
    # The connector's own methods use the same client, hence the same token.
    assert conn.pipe_exists(pipe) is True
    assert fake_api['logins'] == 1


def test_native_calls_warn_about_a_failed_login_once(fake_api, capsys):
    fake_api['reject'] = True
    conn = _connector(
        'w16s_warn_once', host='127.0.0.1', port=fake_api['port'], protocol='http',
        username='u', password='p',
    )
    pipe = mrsm.Pipe('w16s', 'warn_once', instance=conn, cache=False)
    for _ in range(4):
        _native_reads(pipe)
    assert capsys.readouterr().err.count('Failed to log into') == 1


def test_a_pipe_on_a_connector_with_other_attributes_gets_its_own_client(fake_api):
    """The shared client is the Python connector's with the same attributes, never another's."""
    one = _connector(
        'w16s_same_label', host='127.0.0.1', port=fake_api['port'], protocol='http',
        username='u', password='p',
    )
    pipe = mrsm.Pipe('w16s', 'own_client', instance=one, cache=False)
    assert pipe.get_rowcount() == 3
    assert fake_api['logins'] == 1
    two = _connector(
        'w16s_same_label_2', host='127.0.0.1', port=fake_api['port'], protocol='http',
        username='other', password='p',
    )
    assert mrsm.Pipe('w16s', 'own_client', instance=two, cache=False).get_rowcount() == 3
    assert fake_api['logins'] == 2


def test_changing_the_credentials_of_a_live_connector_logs_in_again(fake_api):
    conn = _connector(
        'w16s_new_password', host='127.0.0.1', port=fake_api['port'], protocol='http',
        username='u', password='first',
    )
    pipe = mrsm.Pipe('w16s', 'new_password', instance=conn, cache=False)
    assert pipe.get_rowcount() == 3
    assert (fake_api['logins'], fake_api['last_login']['password']) == (1, 'first')
    # The connector's own methods and the native flow both use the changed attributes.
    conn.password = 'second'
    assert conn.pipe_exists(pipe) is True
    assert (fake_api['logins'], fake_api['last_login']['password']) == (2, 'second')
    assert pipe.get_rowcount() == 3
    assert fake_api['logins'] == 2
    conn.username = 'other'
    assert pipe.get_rowcount() == 3
    assert (fake_api['logins'], fake_api['last_login']['username']) == (3, 'other')
    assert conn.URI.startswith('http://other:second@')
