"""Publish packages current source without importing it; non-admin calls are refused."""

from tests.api_host._helpers import extract_json, run_python
from tests.api_host.test_plugin_authoring import _run, plugins_dir  # noqa: F401


def test_publish_archive_uses_current_sources_and_cli_filters(plugins_dir):
    root, plugins = plugins_dir
    package = plugins / 'rc30_package'
    package.mkdir()
    (package / '__init__.py').write_text(
        '"""Package description."""\n__version__ = "2.3.4"\nraise RuntimeError("must not import")\n')
    (package / 'helper.py').write_text('VALUE = 30\n')
    (package / '__pycache__').mkdir()
    (package / '__pycache__' / 'helper.pyc').write_bytes(b'not source')
    (package / '.private').write_text('not for upload')
    (plugins / 'rc30_single.py').write_text('"""Single file."""\n__version__ = "1.0"\nVALUE = 1\n')
    out = extract_json(run_python(root, plugins, '''
import io, json, pathlib, tarfile
from meerschaum import _core
out = {}
for name in ('rc30_single', 'rc30_package'):
    package = _core.plugin_archive(name)
    with tarfile.open(fileobj=io.BytesIO(package.pop('archive')), mode='r:gz') as archive:
        package['files'] = {member.name: archive.extractfile(member).read().decode()
                            for member in archive if member.isfile()}
    out[name] = package
ok, msg, created = _core.bootstrap_plugin('rc30_native', 'Rust', True, ['fetch'])
assert ok, msg
package = _core.plugin_archive('rc30_native')
with tarfile.open(fileobj=io.BytesIO(package.pop('archive')), mode='r:gz') as archive:
    package['files'] = sorted(archive.getnames())
out['native'] = package
print('JSON:' + json.dumps(out))
'''))
    assert out['rc30_single']['version'] == '1.0'
    assert out['rc30_single']['description'] == 'Single file.'
    assert list(out['rc30_single']['files']) == ['rc30_single.py']
    assert out['rc30_package']['version'] == '2.3.4'
    assert out['rc30_package']['description'] == 'Package description.'
    assert sorted(out['rc30_package']['files']) == ['rc30_package/__init__.py', 'rc30_package/helper.py']
    assert out['rc30_package']['files']['rc30_package/helper.py'] == 'VALUE = 30\n'
    assert out['native']['files'] == ['rc30_native/Cargo.toml', 'rc30_native/plugin.toml',
                                      'rc30_native/src/lib.rs']


def test_publish_refuses_non_admins_and_unconfigured_repositories(plugins_dir):
    root, plugins = plugins_dir
    (plugins / 'rc30_access.py').write_text('VALUE = 30\n')
    out = extract_json(_run(root, plugins, '''
import json, uuid
from meerschaum.api.dash import plugin_publish as publish
from meerschaum.api.dash._plugins._policy import rights_for_session
admin = sign_in('rc30-admin', user_type='admin')
viewer = sign_in('rc30-viewer', role='viewer')
context = {'name': 'rc30_access', 'nonce': str(uuid.uuid4())}
def as_(session):
    return rights_for_session(session), session.get('session-id')
print('JSON:' + json.dumps({
    'anonymous': publish.publish(context, 'api:mrsm', *as_({})),
    'viewer': publish.publish(context, 'api:mrsm', *as_(viewer)),
    'login': publish.login_repository(context, 'api:mrsm', *as_(viewer), 'password',
                                      'someone', 'secret', '', '', '')[:2],
    'unknown': publish.publish(context, 'api:notconfigured', *as_(admin)),
    'traversal': publish.publish({'name': '../rc30_access'}, 'api:mrsm', *as_(admin)),
    'repositories': publish.repositories(rights_for_session(viewer)),
}))
'''))
    for key in ('anonymous', 'viewer', 'login'):
        assert out[key] == [False, 'Only administrators and team plugin managers can publish installed plugins.']
    assert out['unknown'] == [False, 'Select a configured API repository.']
    assert out['traversal'] == [False, 'This plugin is not installed.']
    assert out['repositories'] == []


def test_publish_storage_preserves_other_settings_and_reports_write_failures(plugins_dir):
    root, plugins = plugins_dir
    out = extract_json(run_python(root, plugins, '''
import copy, json, os
from unittest.mock import patch
import meerschaum as mrsm
from meerschaum.config import get_config
from meerschaum.config._read_config import read_config
from meerschaum.config._edit import write_config
from meerschaum.api.dash import plugin_publish as publishing
config = read_config(keys=['meerschaum'], write_missing=False, substitute=False)
api = config['meerschaum']['connectors']['api']
api['rc30save'] = {'host': '127.0.0.1', 'port': 18400, 'protocol': 'http',
                   'username': 'old', 'password': 'old-test-password', 'verify': False}
api['rc30other'] = {'host': '127.0.0.1', 'port': 18401, 'password': 'other-test-password'}
assert write_config(config)
get_config('meerschaum', 'connectors', 'api').update(copy.deepcopy(api))
conn = mrsm.get_connector('api:rc30save', refresh=True)
before = copy.deepcopy(config)
publishing._save_credentials('api:rc30save', conn, {'api_key': 'fixture-key'})
after = read_config(keys=['meerschaum'], write_missing=False, substitute=False)
saved = after['meerschaum']['connectors']['api']['rc30save']
assert saved['api_key'] == 'fixture-key' and saved['password'] is None
assert saved['verify'] is False and saved['port'] == 18400
before['meerschaum']['connectors']['api'].pop('rc30save')
without_selected = copy.deepcopy(after)
without_selected['meerschaum']['connectors']['api'].pop('rc30save')
assert without_selected == before
assert mrsm.get_connector('api:rc30save').login_scheme == 'api_key'
with patch('meerschaum.config._edit.write_config', return_value=False):
    try:
        publishing._save_credentials('api:rc30save', conn, {'api_key': 'not-saved'})
        raise AssertionError('A failed write must be reported')
    except publishing.PublishError:
        pass
assert read_config(keys=['meerschaum'], write_missing=False, substitute=False) == after
assert mrsm.get_connector('api:rc30save').api_key == 'fixture-key'
os.environ['MRSM_API_RC30SAVE'] = 'http://environment:controlled@127.0.0.1:18400'
try:
    publishing._save_credentials('api:rc30save', conn, {'api_key': 'not-saved'})
    raise AssertionError('Environment credentials would override the saved key')
except publishing.PublishError as error:
    assert 'environment settings' in str(error)
assert read_config(keys=['meerschaum'], write_missing=False, substitute=False) == after
browser = {'session': 'session-a', 'repositories': {'api:rc30save': {
    'url': conn.url, 'credentials': {'api_key': 'temporary-key'}}}}
assert publishing.browser_credentials(browser, ('session-a', 'api:rc30save'), conn.url)
assert publishing.browser_credentials(browser, ('session-b', 'api:rc30save'), conn.url) is None
assert publishing.browser_credentials(browser, ('session-a', 'api:rc30save'), 'http://127.0.0.1:18402') is None
print('JSON:' + json.dumps({'preserved': True}))
'''))
    assert out == {'preserved': True}
    fresh = extract_json(run_python(root, plugins, '''
import json, meerschaum as mrsm
conn = mrsm.get_connector('api:rc30save')
print('JSON:' + json.dumps({'saved': conn.api_key == 'fixture-key',
                          'scheme': conn.login_scheme}))
'''))
    assert fresh == {'saved': True, 'scheme': 'api_key'}


THIS_SERVER_PUBLISH = '''
import base64, http.server, json, os, threading, uuid
from meerschaum.api.host import HOST_CONFIG_ENV
from meerschaum.api.dash import plugin_publish as publish
from meerschaum.api.dash._plugins._policy import rights_for_session

TEAMS_CODE

posts = []
post_bodies = []
answer = {'body': b'[true, "Success"]'}

class Server(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, body):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply(404, b'{"detail": "Not Found"}')

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get('Content-Length') or 0))
        post_bodies.append(raw)
        bearer = (self.headers.get('Authorization') or '').split(' ', 1)[-1]
        payload = bearer.split('.')[1] if bearer.count('.') == 2 else ''
        claims = json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4))) if payload else {}
        posts.append({'path': self.path.split('?', 1)[0], 'sub': claims.get('sub'), 'scopes': claims.get('scopes')})
        self.reply(200, answer['body'])

server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Server)
threading.Thread(target=server.serve_forever, daemon=True).start()
os.environ[HOST_CONFIG_ENV] = json.dumps({
    **json.loads(os.environ.get(HOST_CONFIG_ENV) or '{}'),
    'server_url': 'http://127.0.0.1:%d' % server.server_address[1],
})
'''


def test_an_isolated_member_publishes_to_this_server_as_their_session(plugins_dir):
    """
    A member of an isolated team whose team grants no API connector publishes to this server's
    repository as their console session: no connector or credentials, the upload carries a
    bearer of theirs, and the server's answer (its ownership refusal included) is shown. Other
    viewers' choices are unchanged.
    """
    from tests.api_host.test_team_plugins import TEAMS
    root, plugins = plugins_dir
    (plugins / 'tp_pub_gauge.py').write_text('"""Gauge."""\n__version__ = "1.0"\n')
    out = extract_json(_run(root, plugins, THIS_SERVER_PUBLISH.replace('TEAMS_CODE', TEAMS) + '''
member = sign_in('tp-pub-member', role='editor', teams={'tp-pub-lab': 'member'})
team_settings('tp-pub-lab', isolated=True, plugins_write=True, plugins=['tp_pub_gauge'])
admin = sign_in('tp-pub-admin', user_type='admin')
context = {'name': 'tp_pub_gauge', 'nonce': str(uuid.uuid4())}
rights = rights_for_session(member)
session_id = member['session-id']
out = {
    'member': publish.repositories(rights, 'tp_pub_gauge'),
    'admin': publish.repositories(rights_for_session(admin), 'tp_pub_gauge'),
    'status': list(publish.repository_status(context, publish.THIS_SERVER, rights, session_id)),
    'published': list(publish.publish(context, publish.THIS_SERVER, rights, session_id)),
    'login': list(publish.login_repository(
        context, publish.THIS_SERVER, rights, session_id, 'api_key', '', '', '', '', 'k',
    )[:2]),
}
answer['body'] = b'[false, "User \\'tp-pub-member\\' cannot edit plugin \\'tp_pub_gauge\\'."]'
out['refused'] = list(publish.publish(context, publish.THIS_SERVER, rights, session_id))
out['posts'] = posts
dialog = str(publish.build_publish_dialog('tp_pub_gauge', None, rights))
out['label'] = 'This server' in dialog
server.shutdown()
print('JSON:' + json.dumps(out))
'''))
    assert out['member'] == ['__this_server__'], out
    assert '__this_server__' not in out['admin'], out
    assert out['status'] == [True, 'Ready to publish to this server.'], out
    assert out['published'] == [True, "Published 'tp_pub_gauge' to this server."], out
    assert out['login'][0] is False, out
    assert out['refused'] == [False, "User 'tp-pub-member' cannot edit plugin 'tp_pub_gauge'."], out
    assert [post['path'] for post in out['posts']] == ['/plugins/tp_pub_gauge'] * 2, out
    assert {post['sub'] for post in out['posts']} == {'tp-pub-member'}, out
    assert 'plugins:write' in out['posts'][0]['scopes'], out
    assert out['label'] is True


def test_secure_mode_offers_no_repository_to_members(plugins_dir):
    """Under `--secure`, members manage no plugins, so this server is not offered either."""
    from tests.api_host.test_team_plugins import TEAMS
    root, plugins = plugins_dir
    (plugins / 'tp_sec_gauge.py').write_text('VALUE = 1\n')
    out = extract_json(_run(root, plugins, THIS_SERVER_PUBLISH.replace('TEAMS_CODE', TEAMS) + '''
member = sign_in('tp-sec-member', role='editor', teams={'tp-sec-lab': 'member'})
team_settings('tp-sec-lab', isolated=True, plugins_write=True, plugins=['tp_sec_gauge'])
context = {'name': 'tp_sec_gauge', 'nonce': str(uuid.uuid4())}
rights = rights_for_session(member)
print('JSON:' + json.dumps({
    'repositories': publish.repositories(rights, 'tp_sec_gauge'),
    'published': list(publish.publish(context, publish.THIS_SERVER, rights, member['session-id'])),
    'posts': posts,
}))
server.shutdown()
''', host_config={'mrsm_instance': 'sql:apihosttest', 'webterm': True, 'actions_non_admin': False}))
    assert out['repositories'] == [], out
    assert out['published'][0] is False, out
    assert out['posts'] == [], out


def test_isolated_member_can_publish_an_unpacked_team_plugin(plugins_dir):
    """
    A plugin unpacked only into `<root>/team_plugins` (never in host `plugins/`) can be published,
    and a browser-forged `context['path']` pointing outside the plugin directories is ignored by
    Publish and rejected by `_core.plugin_archive`.
    """
    from tests.api_host.test_team_plugins import TEAMS
    root, plugins = plugins_dir
    team_plugins = root / 'team_plugins'
    team_plugins.mkdir(parents=True, exist_ok=True)
    (team_plugins / 'tp_unpacked_pub.py').write_text("__version__ = '0.2.0'\nVALUE = 42\n")
    assert not (plugins / 'tp_unpacked_pub.py').exists()
    secret_file = root / 'secret_outside.txt'
    secret_file.write_text('TOP_SECRET_CREDENTIAL_DO_NOT_LEAK\n')
    outside_dir = root / 'outside_attack'
    outside_dir.mkdir(parents=True, exist_ok=True)
    forged_link = outside_dir / 'tp_unpacked_pub.py'
    forged_link.symlink_to(secret_file)
    ### Also test a linked top-level entry and linked package `__init__.py` inside `team_plugins`.
    top_link = team_plugins / 'tp_link_top.py'
    top_link.symlink_to(secret_file)
    pkg_link_dir = team_plugins / 'tp_link_pkg'
    pkg_link_dir.mkdir(parents=True, exist_ok=True)
    (pkg_link_dir / '__init__.py').symlink_to(secret_file)
    out = extract_json(_run(root, plugins, THIS_SERVER_PUBLISH.replace('TEAMS_CODE', TEAMS) + f'''
import io, tarfile
from meerschaum import _core
member = sign_in('tp-unp-member', role='editor', teams={{'tp-unp-lab': 'member'}})
team_settings('tp-unp-lab', isolated=True, plugins_write=True, plugins=['tp_unpacked_pub'])
context = {{
    'name': 'tp_unpacked_pub',
    'nonce': str(uuid.uuid4()),
    'path': {str(forged_link)!r},
}}
rights = rights_for_session(member)
published = list(publish.publish(context, publish.THIS_SERVER, rights, member['session-id']))
direct_err = None
try:
    _core.plugin_archive('tp_unpacked_pub', directory={str(outside_dir)!r})
except ValueError as exc:
    direct_err = str(exc)
top_link_err = None
try:
    _core.plugin_archive('tp_link_top', directory={str(team_plugins)!r})
except ValueError as exc:
    top_link_err = str(exc)
pkg_link_err = None
try:
    _core.plugin_archive('tp_link_pkg', directory={str(team_plugins)!r})
except ValueError as exc:
    pkg_link_err = str(exc)
### Inspect the actual gzip archive uploaded by `publish.publish(...)` above.
raw_post = post_bodies[0]
gz_start = raw_post.index(b'\\x1f\\x8b')
gz_end = raw_post.rindex(b'\\r\\n--')
with tarfile.open(fileobj=io.BytesIO(raw_post[gz_start:gz_end]), mode='r:gz') as tf:
    contents = {{m.name: tf.extractfile(m).read().decode('utf-8') for m in tf.getmembers() if m.isfile()}}
print('JSON:' + json.dumps({{
    'published': published,
    'posts': posts,
    'direct_err': direct_err,
    'top_link_err': top_link_err,
    'pkg_link_err': pkg_link_err,
    'contents': contents,
}}))
server.shutdown()
''', host_config={'mrsm_instance': 'sql:apihosttest', 'webterm': True, 'actions_non_admin': True}))
    assert out['published'] == [True, "Published 'tp_unpacked_pub' to this server."], out
    assert len(out['posts']) == 1 and out['posts'][0]['path'] == '/plugins/tp_unpacked_pub', out
    assert out['direct_err'] and 'outside' in out['direct_err'], out
    assert out['top_link_err'] and 'symlink' in out['top_link_err'], out
    assert out['pkg_link_err'] and 'symlink' in out['pkg_link_err'], out
    assert all('TOP_SECRET_CREDENTIAL_DO_NOT_LEAK' not in v for v in out['contents'].values()), out
    assert any('VALUE = 42' in v for v in out['contents'].values()), out
