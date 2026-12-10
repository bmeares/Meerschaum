#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Plugins -> Install for a member of an isolated team (ADR 0015): an unpack install, run as a real
job against a plugin repository on loopback.
"""

from tests.api_host._helpers import extract_json
from tests.api_host.test_team_plugins import _run, plugins_dir  # noqa: F401 (a fixture)


def test_an_isolated_members_console_install_unpacks_a_granted_plugin(plugins_dir):
    """
    Plugins -> Install for a member of an isolated team (ADR 0015): the run is the member's own,
    with no team, so it runs outside the team's sandbox, and it only unpacks the plugin from this
    server: its `setup()` and requirements do not run. A real job installs from a repository on
    loopback that serves the archive as the API does.
    """
    root, plugins = plugins_dir
    out = extract_json(_run(root, plugins, '''
import http.server, io, json, os, pathlib, tarfile, threading, time
from meerschaum.api.dash._plugins import _lifecycle
from meerschaum.api.dash._plugins._policy import rights_for_session
from meerschaum.api.dash.callbacks import plugins as callbacks
from meerschaum.jobs import Job

marker = pathlib.Path(os.environ['MRSM_ROOT_DIR']) / 'setup-ran'
source = (
    "__version__ = '1.0.0'\\nrequired = ['mrsm_syn_pkg']\\n"
    "def setup(**kw):\\n    open(%r, 'w').write('ran')\\n    return True, 'set up'\\n" % str(marker)
).encode()
buffer = io.BytesIO()
with tarfile.open(fileobj=buffer, mode='w:gz') as archive:
    info = tarfile.TarInfo('tp_un_gauge/__init__.py')
    info.size = len(source)
    archive.addfile(info, io.BytesIO(source))
archive_bytes = buffer.getvalue()
requests = []

class Repository(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def answer(self, status, body, content_type='application/json'):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split('?', 1)[0]
        requests.append(['GET', path])
        if path == '/plugins/tp_un_gauge':
            return self.answer(200, archive_bytes, 'application/gzip')
        if path == '/plugins/tp_un_gauge/attributes':
            return self.answer(200, b'{}')
        return self.answer(404, b'{"detail": "Not Found"}')

    def do_POST(self):
        path = self.path.split('?', 1)[0]
        requests.append(['POST', path])
        self.rfile.read(int(self.headers.get('Content-Length') or 0))
        if path == '/_mrsm/team-scopes/refresh' and self.headers.get('x-mrsm-host-token'):
            return self.answer(204, b'')
        if path == '/login':
            return self.answer(200, json.dumps({
                'access_token': 'synthetic', 'token_type': 'bearer',
                'expires': '2999-01-01T00:00:00.000000',
            }).encode())
        if path == '/tokens/validate':
            return self.answer(200, b'true')
        return self.answer(404, b'{"detail": "Not Found"}')

server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Repository)
threading.Thread(target=server.serve_forever, daemon=True).start()
from meerschaum.api.host import HOST_CONFIG_ENV
os.environ[HOST_CONFIG_ENV] = json.dumps({
    **json.loads(os.environ.get(HOST_CONFIG_ENV) or '{}'),
    'server_url': 'http://127.0.0.1:%d' % server.server_address[1],
})

member = sign_in('tp-un-member', role='editor', teams={'tp-un-lab': 'member'})
team_settings('tp-un-lab', isolated=True, plugins_write=True, plugins=['tp_un_gauge'])

alert, run, _ = callbacks.run_plugin_action('install', 'tp_un_gauge', member)
job_name = run['job']
job = Job(job_name)
began = time.time()
while job.status != 'stopped' and time.time() - began < 120:
    time.sleep(0.25)
properties = job.daemon.properties
viewer = rights_for_session(member).viewer
### Origin is visible to the console (for Update) even though the plugin lives in team_plugins.
installed_rows = {row['name']: row for row in _lifecycle.get_installed_plugins()}
origin_seen = (installed_rows.get('tp_un_gauge') or {}).get('origin')

### Console Upload with replace=True overwrites in team_plugins, never spilling into host plugins/.
import base64
replacement_b64 = 'data:text/x-python;base64,' + base64.b64encode(
    b"__version__ = '1.0.1'\\n"
).decode('ascii')
uploaded_ok, uploaded_msg, _ = _lifecycle.upload_plugin(
    [replacement_b64], ['tp_un_gauge.py'], 'tp_un_gauge', None, True, rights_for_session(member),
)
from meerschaum.plugins import get_plugins_names
host_discovered = 'tp_un_gauge' in (get_plugins_names() or [])

### Revoking the grant before polling completion must NOT re-add the grant on reconcile.
team_settings('tp-un-lab', isolated=True, plugins_write=True, plugins=[])
from meerschaum.api.dash import access as dash_access
dash_access.forget()
reconciled = _lifecycle.reconcile_plugin_run(job_name, viewer)
import meerschaum as mrsm
from meerschaum.api import get_api_connector
lab_after = mrsm.Team('tp-un-lab', instance=get_api_connector()).attributes.get('plugins') or []

dest = pathlib.Path(os.environ['MRSM_PLUGINS_DIR'])
unpacked = pathlib.Path(os.environ['MRSM_ROOT_DIR']) / 'team_plugins'
out = {
    'run': run,
    'status': job.status,
    'result': list(job.result),
    'owner': properties.get('owner'),
    'team': properties.get('team'),
    'unpack': (job.env or {}).get('MRSM_PLUGIN_UNPACK'),
    'reconciled': [reconciled.get('status'), reconciled.get('success'), reconciled.get('recorded')],
    'origin_seen': origin_seen,
    'uploaded': [uploaded_ok, uploaded_msg],
    'host_discovered': host_discovered,
    'lab_after_revoke': lab_after,
    'installed': (unpacked / 'tp_un_gauge.py').is_file() or (unpacked / 'tp_un_gauge' / '__init__.py').is_file(),
    'in_host_plugins': (dest / 'tp_un_gauge').exists() or (dest / 'tp_un_gauge.py').exists(),
    'setup_ran': marker.exists(),
    'venv': (pathlib.Path(os.environ['MRSM_ROOT_DIR']) / 'venvs' / 'tp_un_gauge').exists(),
    'requests': requests,
}
job.delete()
server.shutdown()
print('JSON:' + json.dumps(out))
'''))
    assert out['run'] == {'job': out['run']['job'], 'action': 'install', 'plugin': 'tp_un_gauge'}
    assert out['status'] == 'stopped'
    assert out['result'][0] is True, out
    assert 'unpacked only' in out['result'][1]
    ### The member's own run, outside their team's scope.
    assert out['owner'] == 'tp-un-member'
    assert out['team'] is None
    assert out['unpack'] == 'tp_un_gauge'
    assert out['reconciled'] == ['done', True, None], out
    assert out['origin_seen'] == 'api:this_server', out
    assert out['uploaded'][0] is True, out
    assert ['POST', '/_mrsm/team-scopes/refresh'] in out['requests']
    assert out['host_discovered'] is False, out
    assert out['lab_after_revoke'] == [], out
    ### The plugin stays in the team-only unpacked dir (never host plugins), and none of its code ran.
    assert out['installed'] is True
    assert out['in_host_plugins'] is False
    assert out['setup_ran'] is False
    assert out['venv'] is False
    assert ['GET', '/plugins/tp_un_gauge'] in out['requests']


def test_an_install_unpacks_whenever_the_members_runs_belong_to_an_isolated_team(plugins_dir):
    """
    The console decides an unpack install by the team a member's runs belong to (their primary
    team), not by whether all of their teams are isolated: a member of an isolated and an open
    team whose primary team is the isolated one unpacks; with the open team primary, the install
    runs as before. An unpack install comes only from this server, and never without
    `MRSM_PLUGIN_UNPACK`.
    """
    root, plugins = plugins_dir
    out = extract_json(_run(root, plugins, '''
import json, os, time
import jwt
import meerschaum.jobs
from meerschaum.core import User
from meerschaum.api import get_api_connector
from meerschaum.api._oauth2 import manager
from meerschaum.api.host import HOST_CONFIG_ENV
from meerschaum.api.dash import access
from meerschaum.api.dash._plugins import _lifecycle

os.environ[HOST_CONFIG_ENV] = json.dumps({
    **json.loads(os.environ.get(HOST_CONFIG_ENV) or '{}'),
    'server_url': 'http://127.0.0.1:1',
})

started = []

class FakeJob:
    def __init__(self, name, sysargs, env=None, executor_keys=None, _properties=None):
        started.append({'sysargs': sysargs, 'env': env or {}, 'team': (_properties or {}).get('team')})

    def start(self):
        return True, 'started'

meerschaum.jobs.Job = FakeJob

def member(username, primary):
    sign_in(username, role='editor', teams={'tp-mx-lab': 'member', 'tp-mx-open': 'member'})
    conn = get_api_connector()
    attributes = dict(conn.get_user_attributes(User(username, instance=conn)) or {})
    attributes['primary_team'] = primary
    ok, msg = conn.set_user_attributes(User(username, instance=conn), attributes)
    assert ok, msg
    access.forget()

member('tp-mx-iso', 'tp-mx-lab')
member('tp-mx-open-first', 'tp-mx-open')
team_settings('tp-mx-lab', isolated=True, plugins_write=True, plugins=['tp_mx_gauge'])
team_settings('tp-mx-open', plugins_write=True)

install = ['install', 'plugins', 'tp_mx_gauge', '-r', _lifecycle.THIS_SERVER_REPOSITORY]
results = [
    _lifecycle.start_plugin_run(install, 'tp-mx-iso')[0],
    _lifecycle.start_plugin_run(install + ['--force'], 'tp-mx-iso')[0],
    _lifecycle.start_plugin_run(['install', 'plugins', 'tp_mx_gauge', '-r', 'api:elsewhere'], 'tp-mx-iso')[0],
    _lifecycle.start_plugin_run(install, 'tp-mx-open-first')[0],
]
conn_spec = json.loads(started[0]['env']['MRSM_API_THIS_SERVER'])
claims = jwt.decode(conn_spec['api_key'], manager.secret, algorithms=[manager.algorithm])
print('JSON:' + json.dumps({
    'results': [list(r) for r in results],
    'started': started,
    'unpack_claims': [claims['sub'], claims['scopes'], (claims['exp'] - time.time()) / 60],
}))
'''))
    results, started = out['results'], out['started']
    assert [ok for ok, _ in results] == [True, True, False, True], results
    assert "only be installed from this server" in results[2][1]
    ### The isolated primary team: unpack installs, with no team, carrying a 5-min plugins:read bearer.
    assert [run['env'].get('MRSM_PLUGIN_UNPACK') for run in started[:2]] == ['tp_mx_gauge'] * 2
    assert [run['team'] for run in started[:2]] == [None, None]
    sub, scopes, minutes = out['unpack_claims']
    assert sub == 'tp-mx-iso' and scopes == ['plugins:read'] and 4 < minutes <= 5, out['unpack_claims']
    ### The open primary team: the install runs as before, in that team.
    assert 'MRSM_PLUGIN_UNPACK' not in started[2]['env']
    assert started[2]['team'] == 'tp-mx-open'
    assert len(started) == 3
