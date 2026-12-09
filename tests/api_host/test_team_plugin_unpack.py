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
reconciled = _lifecycle.reconcile_plugin_run(job_name, viewer)
dest = pathlib.Path(os.environ['MRSM_PLUGINS_DIR'])
out = {
    'run': run,
    'status': job.status,
    'result': list(job.result),
    'owner': properties.get('owner'),
    'team': properties.get('team'),
    'unpack': (job.env or {}).get('MRSM_PLUGIN_UNPACK'),
    'reconciled': [reconciled.get('status'), reconciled.get('success')],
    'installed': (dest / 'tp_un_gauge' / '__init__.py').is_file(),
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
    assert out['reconciled'] == ['done', True]
    ### The plugin is in place, and none of its code ran.
    assert out['installed'] is True
    assert out['setup_ran'] is False
    assert out['venv'] is False
    assert ['GET', '/plugins/tp_un_gauge'] in out['requests']
