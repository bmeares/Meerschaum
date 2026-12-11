#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Plugins -> Install for a member of an isolated team (ADR 0015): the console asks the Main API to
start the run (`POST /execute/plugins/{name}`), and the unpack install runs as a real job against
a plugin repository on loopback. The stand-in server here starts the job the Main API builds
(`crates/meerschaum-server/src/routes/execute/plugin_runs.rs`, tested in
`crates/meerschaum-server/tests/routes_access_suite/console_plugin_runs.rs`).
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
        body = self.rfile.read(int(self.headers.get('Content-Length') or 0))
        if path == '/execute/plugins/tp_un_gauge':
            asked.append(json.loads(body))
            ### The Main API's unpack install: the member's run, with no team.
            name = 'execute-tpun0001'
            job = Job(
                name,
                ['install', 'plugins', 'tp_un_gauge', '-r', 'api:this_server'],
                env={'MRSM_PLUGIN_UNPACK': 'tp_un_gauge', 'MRSM_API_THIS_SERVER': repository_url},
                executor_keys='local',
                _properties={'owner': 'tp-un-member', 'team': None, 'mrsm_execution': {
                    'kind': 'temporary_execution', 'origin': 'console_plugins',
                    'owner': 'tp-un-member', 'plugin': 'tp_un_gauge', 'action': 'install',
                    'unpack': True,
                }},
            )
            started = job.start()
            return self.answer(200, json.dumps({
                'success': started[0], 'message': started[1], 'job': name,
            }).encode())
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

asked = []
server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Repository)
repository_url = 'http://127.0.0.1:%d' % server.server_address[1]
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
    'asked': asked,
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
    assert out['run'] == {'job': 'execute-tpun0001', 'action': 'install', 'plugin': 'tp_un_gauge'}
    ### The console asked the server with the action alone.
    assert out['asked'] == [{'action': 'install'}]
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
