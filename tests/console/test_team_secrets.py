"""Browser, remote CLI and confined consumers share a synthetic team's credential lifecycle."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory

import pytest

from tests.console.conftest import PASSWORD, USERNAME, Server, Tab, mrsm_binary
from tests.console.test_team_plugin_sync import _job_result, _shot
from tests.console.test_webterm import _focus_terminal, _open_terminal, _wait_for_text

pytestmark = pytest.mark.console
TEAM = 'Gauges'
MANAGER = 'gauge-manager'
MEMBER = 'gauge-reader'
OTHER = 'other-gauge-manager'
NAME = 'earth_engine'
FIRST = b'{\n  "fixture": "first synthetic value"\n}\n'
ROTATED = b'{\n  "fixture": "second synthetic value"\n}\n'
ARGS = ['sync', 'pipes', '-c', 'plugin:gauge_auth', '-m', 'checks', '-i', 'sql:gauges']


@pytest.fixture
def credential_server():
    server = Server('team-secrets', native=False, webterm=True, config={
        'api': {'permissions': {'actions': {'non_admin': True},
                                'instances': {'allow_multiple_instances': True,
                                              'allowed_instance_keys': ['sql:*']}}},
        'system': {'api': {'permissions': {'actions': {'non_admin': True}}}},
    })
    with TemporaryDirectory(prefix='t.', dir='/tmp') as scratch:
        server.env['TMPDIR'] = scratch
        try:
            yield server
        finally:
            server.stop()


def _start(server):
    generated = server.python(f"""
import meerschaum as mrsm
from meerschaum.core import User
main = mrsm.get_connector('sql:w7console')
for name in ({MANAGER!r}, {MEMBER!r}, {OTHER!r}):
    assert main.register_user(User(name, {PASSWORD!r}, attributes={{'role': 'operator'}}))[0]
settings = {{'isolated': True, 'plugins_write': True, 'instance': 'sql:gauges', 'plugins': ['gauge_auth']}}
team = mrsm.Team({TEAM!r}, members=[{MEMBER!r}], managers=[{MANAGER!r}], instance=main, attributes=settings)
assert team.register()[0]
other = mrsm.Team('Other', managers=[{OTHER!r}], instance=main,
                  attributes={{'isolated': True, 'plugins_write': True}})
assert other.register()[0]
print(main.get_team({TEAM!r})['id'], main.get_team('Other')['id'])
""")
    assert generated.returncode == 0, generated.stderr
    team_id, other_id = generated.stdout.strip().splitlines()[-1].split()
    db = server.root / 'team_scopes' / team_id / 'cache' / 'gauges.db'
    db.parent.mkdir(parents=True)
    # The offline runner uses a preinstalled plugin environment.
    version = f'python{sys.version_info.major}.{sys.version_info.minor}'
    sites = db.parent.parent / 'venvs' / 'gauge_auth' / 'lib' / version / 'site-packages'
    sites.mkdir(parents=True)
    server.env['MRSM_SQL_GAUGES'] = json.dumps({'flavor': 'sqlite', 'database': str(db), 'teams': [TEAM]})
    plugin = server.root / 'team_plugins' / 'gauge_auth'
    plugin.mkdir(parents=True)
    foreign_file = server.root / 'api' / 'team-secret-runtime' / other_id / NAME
    master_key = server.root / 'api' / 'team-secrets' / 'master.key'
    (plugin / '__init__.py').write_text(f"""import hashlib
from pathlib import Path
def fetch(pipe, **kw):
    import meerschaum as mrsm
    path = mrsm.get_team_secret_path('earth_engine')
    for inaccessible in ({str(foreign_file)!r}, {str(master_key)!r}):
        try:
            Path(inaccessible).read_bytes()
        except PermissionError:
            continue
        raise AssertionError('The Team profile exposed a restricted file.')
    return [{{'digest': hashlib.sha256(path.read_bytes()).hexdigest()}}]
""")
    registered = server.python(f"""
import meerschaum as mrsm
instance = mrsm.get_connector('sql:gauges')
pipe = mrsm.Pipe('plugin:gauge_auth', 'checks', instance=instance, parameters={{
    'columns': {{'primary': 'digest'}}, 'target': 'checks', 'access': {{'team': {TEAM!r}}},
}})
assert instance.register_pipe(pipe)[0]
""")
    assert registered.returncode == 0, registered.stderr
    key = server.root / 'api' / 'team-secrets' / 'master.key'
    key.parent.mkdir(parents=True, mode=0o700)
    with key.open('xb') as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(os.urandom(32))
    mount = server.root / 'api' / 'team-secret-runtime'
    mount.mkdir(mode=0o700)
    # Only this API and its children see the mount. Namespace exit releases it.
    # Keep the real user namespace so the API can verify administrator-owned runtime files.
    # Drop privileges before installing the fixture environment or starting the API.
    server.start((
        'sudo', '-n', '/usr/bin/unshare', '--mount', '--propagation', 'private',
        '/bin/sh', '-ec',
        '/usr/bin/mount -t tmpfs -o "mode=0700,nodev,nosuid,noexec,uid=$2,gid=$3" tmpfs "$1"; '
        'uid=$2; gid=$3; shift 3; exec /usr/bin/setpriv --reuid "$uid" --regid "$gid" '
        '--clear-groups -- /usr/bin/env -i "$@"',
        'credential-fixture', str(mount), str(os.getuid()), str(os.getgid()),
        *(key + '=' + value for key, value in server.env.items()
          if key.startswith(('MRSM_', 'PYTHON')) or key in ('HOME', 'PATH', 'TMPDIR', 'LANG')),
    ))
    return db, team_id


def _cli(server, action, *args, value=None):
    env = dict(server.env, MRSM_API_MANAGER=json.dumps({
        'protocol': 'http', 'host': '127.0.0.1', 'port': server.port,
        'username': MANAGER, 'password': PASSWORD,
    }))
    result = subprocess.run(
        [str(mrsm_binary()), action, 'secrets', TEAM, *args, '-i', 'api:manager'],
        env=env, input=value, capture_output=True, timeout=60,
    )
    assert result.returncode == 0, (result.stdout + result.stderr).decode(errors='replace')
    return result.stdout


def test_isolated_team_secret_lifecycle(context, credential_server):
    server = credential_server
    db, team_id = _start(server)
    page = context.new_page()
    tab = Tab(page, server.base_url)
    tab.login(MANAGER, PASSWORD, path='/dash/teams')
    row = page.locator('#teams-table tr').filter(has=page.get_by_text(TEAM, exact=True))
    row.locator('.dropdown-toggle').click()
    row.get_by_text('Secrets', exact=True).click()
    form = page.locator('#team-secret-dialog')
    form.get_by_label('Secret name').fill(NAME)
    form.get_by_label('Credential file').set_input_files({
        'name': 'fixture.json', 'mimeType': 'application/json', 'buffer': FIRST,
    })
    form.get_by_role('button', name='Save').click()
    form.get_by_text('Credential saved.', exact=True).wait_for()
    assert form.get_by_label('Or enter a value').input_value() == ''
    _shot(form, 'team-secret-saved')
    form.get_by_role('button', name='Close').click()
    names = _cli(server, 'show')
    assert NAME.encode() in names and FIRST not in names
    record = server.root / 'api' / 'team-secrets' / 'records' / team_id
    assert record.is_file() and FIRST not in record.read_bytes()

    url = server.base_url + '/teams/' + TEAM + '/secrets/'
    headers = {}
    for user in (MEMBER, OTHER, USERNAME):
        login = context.request.post(server.base_url + '/login', form={'username': user, 'password': PASSWORD})
        assert login.ok
        headers[user] = {'Authorization': 'Bearer ' + login.json()['access_token']}
        denied = context.request.delete(url + NAME, headers=headers[user])
        assert denied.status in (403, 404)
    other_url = server.base_url + '/teams/Other/secrets/'
    other_response = context.request.put(
        other_url + NAME, headers={**headers[OTHER], 'Content-Type': 'application/octet-stream'},
        data=b'other synthetic credential',
    )
    assert other_response.ok, other_response.text()
    assert context.request.delete(url + NAME).status == 403

    def run_job(name, expected=True):
        result = context.request.post(server.base_url + '/jobs/' + name, headers=headers[MEMBER], data=ARGS)
        assert result.ok and result.json()[0], result.text()
        props = _job_result(server, name)
        assert (props['owner'], props['team_scope']) == (MEMBER, team_id)
        logs = [path.read_text(errors='replace') for path in (server.root / 'logs').glob(name + '.log*')]
        assert props['result'][0] is expected, (
            props['result'][1], [log[-2500:] for log in logs]
        )

        if not expected:
            assert any('Team credential unavailable' in log for log in logs)

    run_job('first-credential-read')
    with sqlite3.connect(db) as conn:
        assert conn.execute('SELECT digest FROM checks').fetchall() == [(hashlib.sha256(FIRST).hexdigest(),)]
    tab.sign_out()
    tab.login(MEMBER, PASSWORD, path='/dash')
    session = next(c['value'] for c in context.cookies() if c['name'] == 'mrsm-session-id')
    terminal = _open_terminal(page, server.base_url, '/webterm/' + session)
    _focus_terminal(terminal)
    with TemporaryDirectory() as local_dir:
        source = Path(local_dir) / 'credential.json'
        source.write_bytes(ROTATED)
        _cli(server, 'register', NAME, '--file', str(source))
    _cli(server, 'register', NAME, '--file', '-', value=ROTATED)
    page.keyboard.type(' '.join(ARGS))
    page.keyboard.press('Enter')
    _wait_for_text(terminal, 'Successfully synced pipes', timeout=120000)
    with sqlite3.connect(db) as conn:
        assert set(conn.execute('SELECT digest FROM checks')) == {
            (hashlib.sha256(payload).hexdigest(),) for payload in (FIRST, ROTATED)
        }
    _shot(page, 'team-secret-terminal')
    _cli(server, 'delete', NAME)
    assert NAME.encode() not in _cli(server, 'show')
    run_job('deleted-credential-read', expected=False)
    assert not record.exists()
    assert all(value not in server.log_path.read_bytes() for value in (FIRST, ROTATED))
