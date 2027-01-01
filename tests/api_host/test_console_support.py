#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The pieces of the web console that need no browser: the line the dashboard's Exec button runs, the
engine views of the pipelines page, the helpers that replaced v4's deleted internals, the session
cache and the host's loopback-TCP transport. Everything runs in a subprocess in host mode with a
temporary root, plugins directory and SQLite instance.
"""

import os
import sys
import time
import socket
import subprocess
import http.client

from tests.api_host._helpers import AS_VIEWER, extract_json, make_env, run_python


def test_exec_builds_the_line_the_terminal_used_to_get(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash.execute import build_sysargs, build_pipe_sysargs

out = {}
out['basic'] = build_sysargs(action='show', subaction='pipes')
out['keys'] = build_sysargs(
    connector_keys=['sql:main', 'plugin:x y'], metric_keys=['m'], location_keys=['a', None],
    tags=['t'], action='sync', subaction='pipes', instance='sql:local',
    flags=['--debug'], input_flags=['--begin', '--end', None], input_flags_texts=['2024-01-01 10:00', '', 'x'],
    allowed_flags=['--debug', '--begin', '--end'],
)
out['text'] = build_sysargs(action='show', subaction='logs', subaction_text="my-job --nopretty 'a b'")
out['omitted'] = build_sysargs(action='sh', subaction='')
out['no_action'] = build_sysargs(action='')
out['bad_flag'] = build_sysargs(action='show', subaction='pipes', flags=['--shell'], allowed_flags=['--debug'])
out['bad_input_flag'] = build_sysargs(
    action='show', subaction='pipes', input_flags=['--executor-keys'], input_flags_texts=['api:x'],
    allowed_flags=['--debug'],
)
out['bad_quote'] = build_sysargs(action='show', subaction='logs', subaction_text="'unterminated")
meta = {'connector_keys': 'sql:main', 'metric_key': 'm', 'location_key': None, 'instance_keys': 'sql:local'}
out['verify'] = build_pipe_sysargs(meta, 'verify')
out['clear_unconfirmed'] = build_pipe_sysargs(meta, 'clear')
out['clear'] = build_pipe_sysargs({**meta, 'location_key': 'l'}, 'clear', confirmed=True)
out['unknown'] = build_pipe_sysargs(meta, 'python')
out['bad_meta'] = build_pipe_sysargs({}, 'sync')
print('JSON:' + json.dumps(out))
'''))
    assert out['basic'] == [['show', 'pipes'], '']
    assert out['keys'] == [[
        'sync', 'pipes', '-c', 'sql:main', 'plugin:x y', '-m', 'm', '-l', 'a', 'None', '-t', 't',
        '-i', 'sql:local', '--debug', '--begin', '2024-01-01 10:00',
    ], '']
    assert out['text'] == [['show', 'logs', 'my-job', '--nopretty', 'a b'], '']
    assert out['omitted'][0] is None and "'sh'" in out['omitted'][1]
    assert out['no_action'][0] is None
    assert out['bad_flag'][0] is None and '--shell' in out['bad_flag'][1]
    assert out['bad_input_flag'][0] is None
    assert out['bad_quote'][0] is None
    assert out['verify'] == [
        ['verify', 'pipes', '-c', 'sql:main', '-m', 'm', '-l', 'None', '-i', 'sql:local'], '',
    ]
    ### A job cannot answer a prompt: a destructive action runs only after the modal, with `--yes`.
    assert out['clear_unconfirmed'][0] is None
    assert out['clear'] == [[
        'clear', 'pipes', '-c', 'sql:main', '-m', 'm', '-l', 'l', '-i', 'sql:local', '--yes',
    ], '']
    assert out['unknown'][0] is None and out['bad_meta'][0] is None


def test_exec_posts_to_the_server_with_a_user_bearer(sandbox):
    """`server_url` in the host config: `POST /execute` with a minted bearer, and its stream path."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json, threading, http.server
import jwt
from meerschaum.api._oauth2 import SECRET
from meerschaum.api.host import HOST_CONFIG_ENV
from tests.quick_users import User
from meerschaum.api import get_api_connector

instance = get_api_connector()
instance.register_user(User('execuser', 'correct-horse-1', type='admin', instance=instance))

seen = {}
class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['content-length'])))
        seen.update(path=self.path, body=body, auth=self.headers.get('authorization'))
        if body['sysargs'][0] == 'nope':
            payload = {'success': False, 'msg': 'refused'}
        else:
            payload = {'success': True, 'msg': 'started', 'job': 'execute-abc', 'stream': '/logs/execute-abc/stream'}
        data = json.dumps(payload).encode()
        self.send_response(200); self.send_header('content-type', 'application/json')
        self.send_header('content-length', str(len(data))); self.end_headers(); self.wfile.write(data)
    def log_message(self, *args): pass

server = http.server.HTTPServer(('127.0.0.1', 0), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
import os
os.environ[HOST_CONFIG_ENV] = json.dumps({'server_url': f'http://127.0.0.1:{server.server_port}/'})

from meerschaum.api.dash import execute
from meerschaum.api.host._server_client import server_url
out = {'url': server_url().startswith('http://127.0.0.1:')}
result = execute.run_action(['sync', 'pipes'], 'execuser')
out['result'] = result
out['seen_path'] = seen['path']
out['seen_body'] = seen['body']
claims = jwt.decode(seen['auth'].split(' ', 1)[1], SECRET, algorithms=['HS256'])
out['claims'] = {'sub': claims['sub'], 'scopes': claims['scopes'], 'ttl': claims['exp'] > 0}
out['refused'] = execute.run_action(['nope'], 'execuser')
server.shutdown()
print('JSON:' + json.dumps(out))
'''))
    assert out['url'] is True
    assert out['result'] == {
        'success': True, 'msg': 'started', 'job': 'execute-abc', 'stream': '/logs/execute-abc/stream',
    }
    assert out['seen_path'] == '/execute' and out['seen_body'] == {'sysargs': ['sync', 'pipes']}
    assert out['claims']['sub'] == 'execuser' and out['claims']['scopes'] == ['*']
    assert out['refused']['success'] is False and out['refused']['msg'] == 'refused'


def test_engine_views_of_the_pipelines_page(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from datetime import datetime, timedelta
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import engine, pipe_refs
from meerschaum.core.Pipeline import Pipeline

instance = get_api_connector()
src = mrsm.Pipe('dp', 'src', instance=instance, columns={'datetime': 'dt'}, dtypes={'dt': 'datetime'})
success, msg = src.sync([{'dt': datetime(2026, 1, 1) + timedelta(hours=i), 'v': i} for i in range(5)])
assert success, msg
mid = mrsm.Pipe(
    'dp', 'mid', instance=instance, columns={'datetime': 'dt'}, dtypes={'dt': 'datetime'},
    parameters={'parents': [{'connector': 'dp', 'metric': 'src'}]},
)
mid.register()
leaf = mrsm.Pipe(
    'dp', 'leaf', 'loc', instance=instance, columns={'datetime': 'dt'}, dtypes={'dt': 'datetime'},
    parameters={'parents': [{'connector': 'dp', 'metric': 'mid'}]},
)
leaf.register()
run = Pipeline(leaf, parents=True).sync()

out = {'run_success': bool(run.success)}
graph = engine.plan_graph(instance)
out['nodes'] = sorted(n['label'] for n in graph['nodes'])
out['edges'] = sorted((pipe_refs.ref_label(e['parent']), pipe_refs.ref_label(e['child'])) for e in graph['edges'])
out['statuses'] = {n['label']: n['status'] for n in graph['nodes']}
out['dependent_actions'] = [n['action'] for n in graph['nodes'] if n['pipe_ref'] != str(src.instance_connector) + '|dp|src|None']
positions = engine.canvas_positions(graph)
out['canvas_cards'] = len(positions)
out['canvas_edges'] = len(graph['edges'])
out['x_by_label'] = {pipe_refs.ref_label(ref): pos[0] for ref, pos in positions.items()}

runs = engine.get_runs(instance)
out['runs'] = len(runs)
out['run_status'] = runs[0]['status']
out['filtered'] = len(engine.get_runs(instance, status='failed'))
out['by_pipe'] = len(engine.get_runs(instance, pipe='dp|leaf'))
out['by_ancestor_label'] = len(engine.get_runs(instance, pipe=str(src)))
out['by_id'] = len(engine.get_runs(instance, run_id=runs[0]['run']['run_id']))
detail = engine.get_run_detail(instance, runs[0]['run']['run_id'])
gantt = engine.gantt_figure(detail)
out['gantt_traces'] = [t['name'] for t in gantt['data']]
out['gantt_actual'] = len(gantt['data'][0]['y'])
out['unknown_run'] = engine.get_run_detail(instance, 'no-such-run')
events = engine.get_run_events(instance, runs[0]['run']['run_id'])
lines = [engine.describe_event(e) for e in events]
out['event_lines'] = [l.split(' ', 1)[1] for l in lines][:3]

relations = engine.relations_of(mid)
out['mid_parents'] = [r['label'] for r in relations['parents']]
out['mid_children'] = [r['label'] for r in relations['children']]
out['href'] = relations['children'][0]['href']
out['unregistered'] = engine.relations_of(mrsm.Pipe('dp', 'ghost', instance=instance))
print('JSON:' + json.dumps(out))
'''))
    assert out['run_success'] is True
    assert all(action != 'root' for action in out['dependent_actions'])
    assert out['nodes'] == ["Pipe('dp', 'leaf', 'loc', instance='sql:apihosttest')", "Pipe('dp', 'mid', instance='sql:apihosttest')", "Pipe('dp', 'src', instance='sql:apihosttest')"]
    assert out['edges'] == [["Pipe('dp', 'mid', instance='sql:apihosttest')", "Pipe('dp', 'leaf', 'loc', instance='sql:apihosttest')"], ["Pipe('dp', 'src', instance='sql:apihosttest')", "Pipe('dp', 'mid', instance='sql:apihosttest')"]]
    assert out['statuses']["Pipe('dp', 'src', instance='sql:apihosttest')"] == 'root'
    assert out['canvas_cards'] == 3 and out['canvas_edges'] == 2
    ### Columns by depth: a parent is left of its child.
    xs = out['x_by_label']
    assert xs["Pipe('dp', 'src', instance='sql:apihosttest')"] < xs["Pipe('dp', 'mid', instance='sql:apihosttest')"] < xs["Pipe('dp', 'leaf', 'loc', instance='sql:apihosttest')"]
    assert out['runs'] >= 1 and out['run_status'] == 'succeeded'
    assert out['filtered'] == 0 and out['by_pipe'] >= 1 and out['by_id'] == 1
    assert out['by_ancestor_label'] >= 1
    assert out['gantt_traces'] == ['Actual']
    assert 1 <= out['gantt_actual'] <= 3
    assert out['unknown_run'] is None
    assert out['event_lines'][0].startswith('Run started')
    assert out['mid_parents'] == ["Pipe('dp', 'src', instance='sql:apihosttest')"] and out['mid_children'] == ["Pipe('dp', 'leaf', 'loc', instance='sql:apihosttest')"]
    assert out['href'] == '/dash/pipes/dp/leaf/loc?instance=sql%3Aapihosttest'
    assert out['unregistered'] == {'parents': [], 'children': []}


def test_layout_handles_cycles_and_isolated_nodes(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash.engine import FLUSH_ACTIONS, action_label, describe_event, gantt_figure, layered_positions, node_status
from meerschaum.api.dash.pipe_refs import ref_label, split_ref

positions = layered_positions(['a|c|m|None', 'b|c|n|None', 'c|c|o|None'], [
    ('a|c|m|None', 'b|c|n|None'), ('b|c|n|None', 'a|c|m|None'),
])
ref = 'i|conn|metric|None'
gantt = gantt_figure({
    'summary': {'run': {'run_id': 'flush-gantt'}},
    'bars': [
        {
            'pipe_ref': ref, 'status': 'flush_pending',
            'actual_start': '2026-10-27T12:00:00Z', 'actual_end': '2026-10-27T12:00:01Z',
        },
        {
            'pipe_ref': 'i|conn|legacy|None', 'status': 'rebuild_pending',
            'actual_start': '2026-10-27T12:00:00Z', 'actual_end': '2026-10-27T12:00:01Z',
        },
    ],
})
out = {
    'count': len(positions),
    'isolated_column': positions['c|c|o|None'][0],
    'label': ref_label('i|conn|metric|loc'),
    'label_no_loc': ref_label('i|conn|metric|None'),
    'split': list(split_ref('i|conn|metric|None')),
    'flush_actions': sorted(FLUSH_ACTIONS),
    'status': [
        node_status(a) for a in (
            'skip', 'incremental', 'backfill', 'flush', 'flush_pending',
            'rebuild', 'rebuild_pending', 'root', 'observe',
        )
    ],
    'labels': {
        a: action_label(a)
        for a in ('flush', 'flush_pending', 'rebuild', 'rebuild_pending')
    },
    'events': {
        ev: describe_event({
            'event': ev, 'ts': '2026-10-27T12:00:01.250000',
            'pipe_ref': ref, 'payload': {'reason': 'definition changed'},
        })
        for ev in ('node_flush_pending', 'node_rebuild_pending')
    },
    'gantt_colors': gantt['data'][0]['marker']['color'],
    'gantt_statuses': gantt['data'][0]['customdata'],
}
print('JSON:' + json.dumps(out))
'''))
    assert out['count'] == 3 and out['isolated_column'] == 0.0
    assert out['label'] == "Pipe('conn', 'metric', 'loc', instance='i')" and out['label_no_loc'] == "Pipe('conn', 'metric', instance='i')"
    assert out['split'] == ['i', 'conn', 'metric', None]
    assert out['flush_actions'] == ['flush', 'flush_pending', 'rebuild', 'rebuild_pending']
    assert out['status'] == [
        'caught_up', 'pending', 'pending', 'flush', 'flush', 'flush', 'flush', 'root', 'observe',
    ]
    assert out['labels'] == {
        'flush': 'Flush required',
        'flush_pending': 'Flush needs approval',
        'rebuild': 'Flush required',
        'rebuild_pending': 'Flush needs approval',
    }
    assert out['events']['node_flush_pending'] == out['events']['node_rebuild_pending']
    assert 'waits for flush approval: definition changed' in out['events']['node_flush_pending']
    assert out['gantt_colors'] == ['token:warn', 'token:warn']
    assert out['gantt_statuses'] == ['flush_pending', 'rebuild_pending']


def test_pipe_query_helpers(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash._support import get_pipe_query, set_pipe_query, get_shell_intro, authenticate_user

instance = get_api_connector()
pipe = mrsm.Pipe('sql:apihosttest', 'q', instance=instance, parameters={'fetch': {'definition': 'SELECT 1 AS a'}})
pipe.register()
out = {'before': get_pipe_query(pipe)}
success, _ = set_pipe_query(pipe, 'SELECT 2 AS a')
pipe = mrsm.Pipe('sql:apihosttest', 'q', instance=instance)
out['after'] = get_pipe_query(pipe)
out['fetch_keys'] = sorted(pipe.parameters['fetch'])
other = mrsm.Pipe('sql:apihosttest', 'plain', instance=instance, parameters={'sql': 'SELECT 3'})
set_pipe_query(other, 'SELECT 4')
out['sql_key'] = other.parameters['sql']
out['none'] = get_pipe_query(mrsm.Pipe('sql:apihosttest', 'empty', instance=instance), warn=False)
out['intro'] = 'v5' in get_shell_intro()

from tests.quick_users import User
instance.register_user(User('loginuser', 'correct-horse-1', instance=instance))
out['good'] = authenticate_user('loginuser', 'correct-horse-1')
out['bad'] = authenticate_user('loginuser', 'wrong-password')
out['unknown'] = authenticate_user('nobody-here', 'correct-horse-1')
out['empty'] = authenticate_user('', '')
print('JSON:' + json.dumps(out))
'''))
    assert out['before'] == 'SELECT 1 AS a'
    assert out['after'] == 'SELECT 2 AS a'
    ### v4 wrote `fetch: {defintion: ...}` here and lost the edit.
    assert out['fetch_keys'] == ['definition']
    assert out['sql_key'] == 'SELECT 4'
    assert out['none'] is None
    assert out['intro'] is True
    assert (out['good'], out['bad'], out['unknown'], out['empty']) == (True, False, False, False)


def test_session_lookups_are_cached_for_a_few_seconds(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash import sessions, session_store

calls = []
real = session_store._get_session_data
def counting(session_id):
    calls.append(session_id)
    return real(session_id)
session_store._get_session_data = counting

### Sessions name registered users (each is bound to its user's credential).
from meerschaum.api import get_api_connector
from tests.quick_users import User
_conn = get_api_connector()
for _name in ('ann', 'bob'):
    assert _conn.register_user(User(_name, 'console-password-1', instance=_conn))[0]

sessions.set_session('00000000-0000-4000-8000-0000000cac01', {'username': 'ann'})
out = {}
out['first'] = sessions.get_username_from_session('00000000-0000-4000-8000-0000000cac01')
out['second'] = sessions.get_username_from_session('00000000-0000-4000-8000-0000000cac01')
out['third'] = sessions.is_session_active('00000000-0000-4000-8000-0000000cac01')
out['store_reads'] = len(calls)
### Changing a session drops its cache entry in this process.
sessions.update_session('00000000-0000-4000-8000-0000000cac01', {'admin': True})
out['updated'] = sessions.get_session_data('00000000-0000-4000-8000-0000000cac01')
### Logging out is immediate here.
sessions.delete_session('00000000-0000-4000-8000-0000000cac01')
out['after_delete'] = sessions.get_username_from_session('00000000-0000-4000-8000-0000000cac01')
out['active_after_delete'] = sessions.is_session_active('00000000-0000-4000-8000-0000000cac01')
### An unknown session is looked up every time (a login is visible at once).
before = len(calls)
unknown = '00000000-0000-4000-8000-0000000cacff'
sessions.get_username_from_session(unknown); sessions.get_username_from_session(unknown)
out['unknown_reads'] = len(calls) - before
### The cache expires.
sessions.set_session('00000000-0000-4000-8000-0000000cac02', {'username': 'bob'})
session_store.SESSION_CACHE_SECONDS = 0.0
sessions.get_username_from_session('00000000-0000-4000-8000-0000000cac02'); n = len(calls)
sessions.get_username_from_session('00000000-0000-4000-8000-0000000cac02')
out['expired_rereads'] = len(calls) - n
print('JSON:' + json.dumps(out))
'''))
    assert (out['first'], out['second'], out['third']) == ('ann', 'ann', True)
    assert out['store_reads'] == 1
    assert out['updated'].pop('credential')
    assert out['updated'] == {'username': 'ann', 'admin': True}
    assert out['after_delete'] is None and out['active_after_delete'] is False
    assert out['unknown_reads'] == 2
    assert out['expired_rereads'] == 1


def test_console_status_and_availability(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.host import console_available, dash_enabled
from meerschaum.api.dash import console_available as probe
from meerschaum.api.host.dash import console_status
out = {'available': console_available(), 'probe': probe(), 'before_build': console_status()}
from meerschaum.api.host import build_app
build_app()
out['after_build'] = console_status()
print('JSON:' + json.dumps(out))
'''))
    assert out['available'] is True and out['probe'] is True
    assert out['before_build']['mounted'] is False
    assert out['after_build']['mounted'] is True and out['after_build']['dash_version']


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def _request(port: int, path: str, headers: dict = None) -> int:
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=10)
    try:
        connection.request('GET', path, headers=headers or {})
        return connection.getresponse().status
    finally:
        connection.close()


def test_the_tcp_transport_refuses_to_start_without_a_token(sandbox):
    """No token, no unauthenticated TCP port: the host exits and says why."""
    root, plugins = sandbox
    env = make_env(root, plugins)
    env.pop('MRSM_API_HOST_PROXY_TOKEN', None)
    result = subprocess.run(
        [sys.executable, '-m', 'meerschaum.api.host', '--tcp', f'127.0.0.1:{_free_port()}'],
        env=env, cwd=str(root), capture_output=True, text=True, timeout=180,
    )
    assert result.returncode != 0
    assert 'MRSM_API_HOST_PROXY_TOKEN' in (result.stdout + result.stderr)


def test_the_tcp_transport_requires_the_proxy_token(sandbox):
    """`--tcp` (the Windows transport): without the token every request is refused."""
    root, plugins = sandbox
    port = _free_port()
    env = make_env(root, plugins)
    env['MRSM_API_HOST_PROXY_TOKEN'] = 'proxy-token-for-the-test'
    proc = subprocess.Popen(
        [sys.executable, '-m', 'meerschaum.api.host', '--tcp', f'127.0.0.1:{port}'],
        env=env, cwd=str(root), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        start_new_session=True,
    )
    good = {'X-Mrsm-Host-Proxy-Token': 'proxy-token-for-the-test'}
    try:
        deadline = time.time() + 120
        status = None
        while time.time() < deadline:
            if proc.poll() is not None:
                raise AssertionError(f"The host exited:\n{proc.stdout.read()[-4000:]}")
            try:
                status = _request(port, '/openapi.json', good)
                break
            except OSError:
                time.sleep(0.3)
        assert status == 200
        assert _request(port, '/openapi.json') == 403
        assert _request(port, '/dash/', {'X-Mrsm-Host-Proxy-Token': 'wrong'}) == 403
        assert _request(port, '/_mrsm/host/status') == 403
        assert _request(port, '/dash/', good) == 200
        # The identity proof the proxy asks for before it forwards anything: answered without the
        # token (the nonce is the proxy's), and only a holder of the token can compute it.
        import hashlib
        import hmac
        connection = http.client.HTTPConnection('127.0.0.1', port, timeout=10)
        try:
            connection.request('GET', '/_mrsm/host/proof?nonce=abc123')
            response = connection.getresponse()
            assert response.status == 200
            expected = hmac.new(
                b'proxy-token-for-the-test', b'abc123', hashlib.sha256,
            ).hexdigest()
            assert response.read().decode('ascii') == expected
        finally:
            connection.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


class _UnixHTTPConnection(http.client.HTTPConnection):
    """`http.client` over a Unix socket."""

    def __init__(self, path: str):
        super().__init__('localhost', timeout=10)
        self._path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(10)
        self.sock.connect(self._path)


def _unix_request(path: str, route: str, headers: dict = None) -> int:
    connection = _UnixHTTPConnection(path)
    try:
        connection.request('GET', route, headers=headers or {})
        return connection.getresponse().status
    finally:
        connection.close()


def test_the_unix_socket_requires_the_proxy_token(sandbox):
    """
    5.1: a host the Rust server started (`MRSM_API_HOST_PROXY_TOKEN` set) refuses requests
    without the token on its Unix socket too: another process of the same user that connects
    to the socket gets `403`, and the token leaves the host's environment before any plugin runs.
    """
    import tempfile
    import shutil
    root, plugins = sandbox
    socket_dir = tempfile.mkdtemp(prefix='tpr-host-')
    socket_path = os.path.join(socket_dir, 'host.sock')
    env = make_env(root, plugins)
    env['MRSM_API_HOST_PROXY_TOKEN'] = 'proxy-token-for-the-unix-test'
    proc = subprocess.Popen(
        [sys.executable, '-m', 'meerschaum.api.host', '--socket', socket_path],
        env=env, cwd=str(root), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        start_new_session=True,
    )
    good = {'X-Mrsm-Host-Proxy-Token': 'proxy-token-for-the-unix-test'}
    try:
        deadline = time.time() + 120
        status = None
        while time.time() < deadline:
            if proc.poll() is not None:
                raise AssertionError(f"The host exited:\n{proc.stdout.read()[-4000:]}")
            try:
                status = _unix_request(socket_path, '/openapi.json', good)
                break
            except OSError:
                time.sleep(0.3)
        assert status == 200
        assert _unix_request(socket_path, '/openapi.json') == 403
        assert _unix_request(socket_path, '/dash/', {'X-Mrsm-Host-Proxy-Token': 'wrong'}) == 403
        assert _unix_request(socket_path, '/_mrsm/host/status') == 403
        with open(f'/proc/{proc.pid}/environ', 'rb') as f:
            initial = f.read()
        ### The process started with it (only the server and this host can read that) ...
        assert b'MRSM_API_HOST_PROXY_TOKEN' in initial
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        shutil.rmtree(socket_dir, ignore_errors=True)


def test_the_host_drops_its_token_from_its_environment(monkeypatch):
    """... and nothing the host starts inherits it."""
    from meerschaum.api.host._app import take_proxy_token
    monkeypatch.setenv('MRSM_API_HOST_PROXY_TOKEN', 'tok')
    assert take_proxy_token() == 'tok'
    assert 'MRSM_API_HOST_PROXY_TOKEN' not in os.environ
    out = subprocess.run(
        [sys.executable, '-c', "import os; print(os.environ.get('MRSM_API_HOST_PROXY_TOKEN'))"],
        capture_output=True, text=True, timeout=60,
    )
    assert out.stdout.strip() == 'None'


def test_the_host_needs_one_transport(sandbox):
    root, plugins = sandbox
    for argv in ([], ['--socket', 'a.sock', '--tcp', '127.0.0.1:1'], ['--tcp', 'nope']):
        result = subprocess.run(
            [sys.executable, '-m', 'meerschaum.api.host'] + argv,
            env=make_env(root, plugins), cwd=str(root), capture_output=True, text=True, timeout=120,
        )
        assert result.returncode == 2, (argv, result.stderr[-500:])


def test_pipe_links_round_trip_each_encoded_key(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from urllib.parse import urlsplit
import meerschaum as mrsm
from meerschaum.api.dash import pipe_refs
from meerschaum.api.dash.components import _walk_components
from meerschaum.api.dash.pages import pipes as pages

### A pipe's page (`pages.pipes.layout`) is built for the keys of its path.
seen = []
for metric, location in [('counts', 'bytes'), ('a/b + c', '%3A'), ('café', None)]:
    ref = '|'.join(map(str, ('sql:apihosttest', 'sql:main', metric, location)))
    url = urlsplit(pipe_refs.pipe_href(ref))
    layout = pages.layout(url.path, 'http://localhost' + url.path + '?' + url.query)
    meta = next(node for node in _walk_components(layout) if getattr(node, 'id', None) == 'pipe-detail-meta').data
    seen.append([meta['connector_keys'], meta['metric_key'], meta['location_key'], meta['instance_keys']])
print('JSON:' + json.dumps(seen))
'''))
    assert out == [
        ['sql:main', 'counts', 'bytes', 'sql:apihosttest'],
        ['sql:main', 'a/b + c', '%3A', 'sql:apihosttest'],
        ['sql:main', 'café', None, 'sql:apihosttest'],
    ]


def test_pipeline_focus_keeps_ancestors_and_descendants(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash.engine import focus_graph
nodes = [{'pipe_ref': ref} for ref in ('source', 'selected', 'output', 'sibling', 'other')]
edges = [{'parent': a, 'child': b} for a, b in [
    ('source', 'selected'), ('selected', 'output'), ('source', 'sibling'),
]]
focused = focus_graph({'nodes': nodes, 'edges': edges, 'warnings': []}, 'selected')
print('JSON:' + json.dumps([node['pipe_ref'] for node in focused['nodes']]))
'''))
    assert out == ['source', 'selected', 'output']


def test_pipeline_groups_and_live_timeline(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from datetime import datetime, timezone, timedelta
from meerschaum.api.dash import build_dash_app
app = build_dash_app()
from meerschaum.api.dash.callbacks.pipelines import build_pipeline_canvas, build_data_range
from meerschaum.api.dash import engine, pipe_refs
refs = ['sql:apihosttest|test|a|None', 'sql:apihosttest|test|b|None', 'sql:apihosttest|test|c|None']
graph = {'nodes': [{'pipe_ref': ref, 'label': pipe_refs.ref_label(ref), 'action': 'skip', 'status': 'caught_up'} for ref in refs],
         'edges': [{'parent': refs[0], 'child': refs[1]}, {'parent': refs[1], 'child': refs[2]}], 'warnings': []}
children = build_pipeline_canvas(graph, refs, {}, None)
world = children[0].children[1].children
stages = [card for card in world.children if card.className == 'pipeline-stage']
groups = [card for card in world.children if card.className == 'pipeline-group']
assert len(stages) == 3 and len(groups) == 0
assert len({card.id['index'] for card in stages}) == 3
assert len(json.loads(world.to_plotly_json()['props']['data-edges'])) == 2
now = datetime.now(timezone.utc)
bar = {'pipe_ref': refs[0], 'status': 'pending', 'actual_start': (now - timedelta(seconds=2)).isoformat(),
       'actual_end': None, 'planned_start': now.isoformat(), 'planned_end': (now + timedelta(seconds=30)).isoformat()}
figure = engine.gantt_figure({'bars': [bar], 'summary': {'run': {'run_id': 'test'}}})
assert figure['data'][0]['x'][0] >= 2000
assert figure['data'][0]['customdata'] == ['running']
assert figure['layout']['uirevision'] == 'test'
### A color is a token, resolved in the theme shown.
assert figure['data'][0]['marker']['color'] == ['token:run'] and '#' not in json.dumps(figure)
range_view = build_data_range({'begin': 10, 'end': 20})
rows = range_view.children[1].children.children
assert [row.children[0].children for row in rows] == ['From', 'To']
assert [row.children[2].children.children for row in rows] == ['10', '20']
assert engine.run_belongs_to_pipeline({'run': {'run_id': 'daily-totals-2026-10-21T10-00-00.123456Z-abcdef01'}}, 'daily-totals')
assert not engine.run_belongs_to_pipeline({'run': {'run_id': 'daily-totals-2026-10-21T10-00-00.123456Z-abcdef01'}}, 'daily')
print('JSON:' + json.dumps({'groups': len(groups), 'stages': len(stages)}))
'''))
    assert out == {'groups': 0, 'stages': 3}


def test_pipeline_live_selection_keeps_history_and_rejects_other_pipeline_runs(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, AS_VIEWER + '''
import json
from types import SimpleNamespace
import dash
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash.callbacks import pipelines as page
from meerschaum.api.dash.callbacks import pipeline_management as management
from meerschaum.api.dash import execute, sessions
from dash.exceptions import PreventUpdate
updates = {}
dash.ctx = SimpleNamespace(triggered_id='pipelines-interval')
dash.set_props = lambda id, props: updates.setdefault(str(id), {}).update(props)
as_viewer('testuser')
page.instances.get_instance = lambda *args, **kwargs: 'sql:apihosttest'
ids = ['daily-2026-10-21T10-00-00.123456Z-abcdef01', 'daily-2026-10-20T10-00-00.123456Z-abcdef01']
runs = [{'run': {'run_id': id}, 'status': 'succeeded', 'counts': {}} for id in ids]
requests = []
def get_runs(*args, **kwargs):
    requests.append(kwargs)
    return runs
page._engine.get_runs = get_runs
page._engine.get_run_detail = lambda instance, id: {'summary': {'run': {'run_id': id}, 'status': 'succeeded'}, 'bars': []}
def render(search):
    return page.render_pipelines('/dash/pipelines', search,
        {'name': 'daily', 'targets': []}, {'pipeline': 'daily', 'run_id': ids[0]},
        None, [], 0, 0, {}, 'sql:apihosttest|test|old-stage|None', {'session-id': 'test'})
result = render('')
assert result[-1]['run_id'] == ids[0]
assert requests[-1]['run_id'] is None and requests[-1]['run_name'] == 'daily'
result = render('?run_id=' + ids[1])
assert result[-1]['run_id'] == ids[1]
result = render('?run_id=weekly-2026-10-21T10-00-00.123456Z-abcdef01')
assert result[-1].get('run_id') is None
assert updates['pipeline-stage-statuses']['data'] == {}
assert updates['pipeline-log-stage']['value'] is None
# Mutations always require an authorized session, then delegate to the server policy.
as_viewer(None)
calls = []
execute.run_action = lambda *args, **kwargs: calls.append((args, kwargs)) or {'success': True, 'job': 'job', 'stream': '/logs/job/stream', 'msg': 'started'}
dash.ctx = SimpleNamespace(triggered_id='pipeline-run-now')
try:
    management.select_or_run_pipeline(1, 'daily', '', {})
    raise AssertionError('Unauthorized run was accepted')
except PreventUpdate:
    pass
assert calls == []
as_viewer('testuser')
sessions.get_username_from_session = lambda session: 'testuser'
management.list_pipelines = lambda *args: {'daily': {'name':'daily','revision':1,'id':'definition'}}
management.select_or_run_pipeline(1, 'daily', '', {'session-id': 'test'})
assert len(calls) == 1
args, kwargs = calls[0]
assert args[0][:5] == ['sync', 'pipelines', 'daily', '-i', 'sql:apihosttest']
assert args[0][5] == '--run-id' and args[1] == 'testuser'
assert kwargs['metadata']['run_id'] == updates['pipeline-live-run']['data']['run_id']
assert kwargs['metadata']['pipeline']['revision'] == 1
assert updates['pipeline-live-run']['data']['pipeline'] == 'daily'
print('JSON:' + json.dumps({'scoped': True, 'authorized': True}))
'''))
    assert out == {'scoped': True, 'authorized': True}
