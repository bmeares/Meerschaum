"""Browser, remote CLI and confined consumers share a synthetic team's credential lifecycle."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

import pytest

from tests.console.conftest import PASSWORD, USERNAME, Server, Tab, mrsm_binary
from tests.console._shots import shot
from tests.console.test_team_plugin_sync import _job_result
from tests.console.test_webterm import _focus_terminal, _open_terminal, _wait_for_text

pytestmark = pytest.mark.console
TEAM = 'Gauges'
MANAGER = 'gauge-manager'
MEMBER = 'gauge-reader'
OTHER = 'other-gauge-manager'
NEW_MANAGER = 'new-gauge-manager'
NAME = 'earth_engine'
FIRST = b'{\n  "fixture": "first synthetic value"\n}\n'
OTHER_VALUE = b'other synthetic credential'
FROM_FILE = bytes([0, 255, 10, 65])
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
from tests.quick_users import User
main = mrsm.get_connector('sql:w7console')
for name in ({MANAGER!r}, {MEMBER!r}, {OTHER!r}, {NEW_MANAGER!r}):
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
    path = mrsm.get_team_secret_path({NAME!r})
    for inaccessible in ({str(foreign_file)!r}, {str(master_key)!r}):
        try:
            Path(inaccessible).read_bytes()
        except PermissionError:
            continue
        raise AssertionError('The Team profile exposed a restricted file.')
    return [{{'digest': hashlib.sha256(path.read_bytes()).hexdigest()}}]
""")
    # The shared host never receives the runtime directory, even while both teams have credentials.
    (server.plugins / 'credential_probe.py').write_text(f"""
import os
from meerschaum.plugins import api_plugin

@api_plugin
def routes(app):
    @app.get('/credential-probe')
    def probe():
        import meerschaum as mrsm
        try:
            mrsm.get_team_secret_path({NAME!r})
        except RuntimeError as error:
            return ['MRSM_TEAM_SECRET_DIR' in os.environ, str(error)]
        return False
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
    launcher = (
        'sudo', '-n', '/usr/bin/unshare', '--mount', '--propagation', 'private',
        '/bin/sh', '-ec',
        '/usr/bin/mount -t tmpfs -o "mode=0700,nodev,nosuid,noexec,uid=$2,gid=$3" tmpfs "$1"; '
        'uid=$2; gid=$3; shift 3; exec /usr/bin/setpriv --reuid "$uid" --regid "$gid" '
        '--clear-groups -- /usr/bin/env -i "$@"',
        'credential-fixture', str(mount), str(os.getuid()), str(os.getgid()),
        *(key + '=' + value for key, value in server.env.items()
          if key.startswith(('MRSM_', 'PYTHON')) or key in ('HOME', 'PATH', 'TMPDIR', 'LANG')),
    )
    server.start(launcher)
    return db, team_id, other_id, launcher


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


@pytest.fixture
def member_context(browser):
    with browser.new_context() as context:
        yield context


def _wait_for(check, message):
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.1)
    pytest.fail(message)


def _check_insecure_console(context):
    page = context.new_page()
    origin = 'http://insecure.example.test'
    requests = []
    page.route(origin + '/**', lambda route: route.fulfill(
        content_type='text/html', body='<button data-team-secret-manager="Gauges">Secrets</button>'))
    page.on('request', lambda request: requests.append(request.url))
    page.goto(origin)
    script = Path(__file__).parents[2] / 'meerschaum/api/dash/assets/team-secrets.js'
    page.add_script_tag(content=script.read_text())
    page.get_by_text('Secrets', exact=True).click()
    assert page.get_by_label('Credential file').is_disabled()
    assert page.get_by_role('button', name='Save').is_disabled()
    assert page.get_by_role('status').inner_text() == 'Team credentials require HTTPS.'
    page.evaluate("document.querySelector('#team-secret-dialog form').requestSubmit()")
    assert not any('/secrets' in url for url in requests)
    page.close()


def test_isolated_team_secret_lifecycle(context, member_context, credential_server):
    _check_insecure_console(context)
    server = credential_server
    db, team_id, other_id, launcher = _start(server)
    page = context.new_page()
    page.emulate_media(color_scheme='dark')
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
    assert 'dbc_dark' in page.locator('body').get_attribute('class').split()
    for prop in ('color', 'backgroundColor'):
        assert form.evaluate('(el, p) => getComputedStyle(el)[p]', prop) == page.locator(
            'body').evaluate('(el, p) => getComputedStyle(el)[p]', prop)
    assert form.get_by_role('status').evaluate('el => getComputedStyle(el).color') != form.evaluate(
        'el => getComputedStyle(el).backgroundColor')
    shot(form, 'team-secret-saved.png')
    shot(page, 'team-secret-saved-page.png')
    form.get_by_role('button', name='Close').click()
    names = _cli(server, 'show')
    assert NAME.encode() in names and FIRST not in names
    record = server.root / 'api' / 'team-secrets' / 'records' / team_id
    assert record.is_file() and FIRST not in record.read_bytes()

    url = server.base_url + '/teams/' + TEAM + '/secrets/'

    def login_headers(user):
        login = context.request.post(server.base_url + '/login', form={'username': user, 'password': PASSWORD})
        assert login.ok
        return {'Authorization': 'Bearer ' + login.json()['access_token']}

    headers = {user: login_headers(user) for user in (MEMBER, OTHER, USERNAME)}
    for user in headers:
        denied = context.request.delete(url + NAME, headers=headers[user])
        assert denied.status in (403, 404)
    read_only = server.python(f"""
from meerschaum import get_connector
from meerschaum.core import Token
from tests.quick_users import User
conn = get_connector('sql:w7console')
token = Token('credential-audit', user=User({MANAGER!r}, instance=conn), instance=conn,
              scopes=['users:read'])
assert token.register()[0]
print(token.get_api_key())
""")
    assert read_only.returncode == 0, read_only.stderr
    reader_headers = {'Authorization': 'Bearer ' + read_only.stdout.strip().splitlines()[-1]}
    assert context.request.delete(url + NAME, headers=reader_headers).status == 403
    other_url = server.base_url + '/teams/Other/secrets/'
    other_response = context.request.put(
        other_url + NAME, headers={**headers[OTHER], 'Content-Type': 'application/octet-stream'},
        data=OTHER_VALUE,
    )
    assert other_response.ok, other_response.text()
    assert context.request.delete(url + NAME).status == 403

    def run_job(name, expected=True, *, user=MEMBER, team=TEAM, scope=team_id, args=ARGS):
        result = context.request.post(server.base_url + '/jobs/' + name, headers=headers[user], data=args)
        assert result.ok and result.json()[0], result.text()
        props = _job_result(server, name)
        assert (props['owner'], props['team'], props['team_scope']) == (user, team, scope)
        assert props['mrsm_team_execution'] is True
        logs = [path.read_text(errors='replace') for path in (server.root / 'logs').glob(name + '.log*')]
        assert props['result'][0] is expected, (
            props['result'][1], [log[-2500:] for log in logs]
        )

        if not expected:
            assert any('Team credential unavailable' in log for log in logs)

    # Leave two names so deleting one on a host that requires separate executors
    # exercises the surviving record as well.
    _cli(server, 'register', 'temporary', '--file', '-', value=b'synthetic disposable value')
    # A new publisher must reconstruct its dedicated tmpfs from the store and key.
    server.stop_process()
    # Replace the catalog behind the same connector label, with a current manager and
    # matching team ID. A second stored team's absence must not destroy its ciphertext.
    foreign = server.root / 'other-catalog.db'
    with sqlite3.connect(server.root / 'w7console.db') as original, sqlite3.connect(foreign) as copy:
        original.backup(copy)
        copy.execute('DROP TABLE mrsm_team_secret_catalog')
        copy.execute("DELETE FROM mrsm_teams WHERE name = 'Other'")
    switched = tuple('MRSM_SQL_W7CONSOLE=sqlite:///' + str(foreign)
                     if entry.startswith('MRSM_SQL_W7CONSOLE=') else entry for entry in launcher)
    server.start(switched, prepare=False)
    wrong_catalog = login_headers(MANAGER)
    assert context.request.get(url.rstrip('/'), headers=wrong_catalog).status == 503
    assert context.request.delete(url + NAME, headers=wrong_catalog).status == 503
    assert record.exists() and record.with_name(other_id).exists()
    server.stop_process()

    config = json.loads(server.env['MRSM_CONFIG'])
    config['api'].setdefault('execution', {})['require_team_executor'] = True
    remote_only = tuple('MRSM_CONFIG=' + json.dumps(config) if entry.startswith('MRSM_CONFIG=')
                        else entry for entry in launcher)
    server.start(remote_only, prepare=False)
    manager_headers = login_headers(MANAGER)
    before_refusal = record.read_bytes()
    refused = context.request.put(url + NAME, headers={
        **manager_headers, 'Content-Type': 'application/octet-stream',
    }, data=b'synthetic prohibited update')
    assert refused.status == 409, refused.text()
    assert record.read_bytes() == before_refusal
    removed = context.request.delete(url + 'temporary', headers=manager_headers)
    assert removed.ok, removed.text()
    assert _cli(server, 'show').decode().count(NAME) == 1
    server.stop_process()
    server.start(launcher, prepare=False)
    headers = {user: login_headers(user) for user in headers}
    run_job('first-credential-read')
    with sqlite3.connect(db) as conn:
        assert conn.execute('SELECT digest FROM checks').fetchall() == [(hashlib.sha256(FIRST).hexdigest(),)]

    # Native consumers read the same name through the directory granted to their own job.
    def check_other_digest(job, team):
        command = f'sha256sum < "$MRSM_TEAM_SECRET_DIR/{NAME}" > "$XDG_CACHE_HOME/{job}"'
        run_job(job, user=OTHER, team=team, scope=other_id, args=['sh', 'eval', command])
        output = server.root / 'team_scopes' / other_id / 'cache' / job
        assert output.read_text().split()[0] == hashlib.sha256(OTHER_VALUE).hexdigest()

    check_other_digest('other-credential-read', 'Other')
    page = member_context.new_page()
    Tab(page, server.base_url).login(MEMBER, PASSWORD, path='/dash')
    # An isolated member cannot fall through to a shared host route.
    probe = server.base_url + '/credential-probe'
    assert member_context.request.get(probe, headers=headers[MEMBER]).status == 404
    shared = context.request.get(probe, headers=headers[USERNAME])
    assert shared.ok, shared.text()
    assert shared.json() == [False, 'Team credential unavailable in this process.']
    session = next(c['value'] for c in member_context.cookies() if c['name'] == 'mrsm-session-id')
    terminal = _open_terminal(page, server.base_url, '/webterm/' + session)
    _focus_terminal(terminal)
    with TemporaryDirectory() as local_dir:
        source = Path(local_dir) / 'credential.json'
        source.write_bytes(FROM_FILE)
        _cli(server, 'register', NAME, '--file', str(source))
    restarted = context.request.post(server.base_url + '/jobs/first-credential-read/start',
                                     headers=headers[MEMBER])
    assert restarted.ok and restarted.json()[0], restarted.text()
    with sqlite3.connect(db) as conn:
        _wait_for(lambda: (hashlib.sha256(FROM_FILE).hexdigest(),) in conn.execute('SELECT digest FROM checks'),
                  'Restarted job did not consume the credential from the local file.')
    _cli(server, 'register', NAME, '--file', '-', value=ROTATED)
    page.keyboard.type(' '.join(ARGS))
    page.keyboard.press('Enter')
    _wait_for_text(terminal, 'Successfully synced pipes', timeout=120000)
    with sqlite3.connect(db) as conn:
        assert set(conn.execute('SELECT digest FROM checks')) == {
            (hashlib.sha256(payload).hexdigest(),) for payload in (FIRST, FROM_FILE, ROTATED)
        }
    shot(page, 'team-secret-terminal.png')

    # An unavailable catalog cannot authorize ciphertext destruction. Wait for the
    # actual published scope change, then restore this fixture's catalog and re-admit.
    scope_file = db.parent.parent / 'scope.json'
    def deleted_scope():
        return bool(json.loads(scope_file.read_text()).get('deleted'))

    with sqlite3.connect(server.root / 'w7console.db') as catalog:
        catalog.execute('ALTER TABLE mrsm_teams RENAME TO offline_teams')
        catalog.commit()
        try:
            _wait_for(deleted_scope, 'The server did not reconcile the unavailable team catalog.')
            assert record.exists() and record.with_name(other_id).exists()
        finally:
            catalog.execute('ALTER TABLE offline_teams RENAME TO mrsm_teams')
            catalog.commit()
        _wait_for(lambda: not deleted_scope(), 'The restored team was not readmitted.')
    run_job('restored-credential-read')
    teams = server.base_url + '/teams/'
    renamed = context.request.post(teams + 'Other/rename', headers=headers[USERNAME],
                                   data={'name': 'Stations'})
    assert renamed.ok, renamed.text()
    assert renamed.json()['team']['id'] == other_id
    check_other_digest('renamed-credential-read', 'Stations')

    # Reuse the old name while the original team's credential is still published.
    created = context.request.post(teams + 'Other/register', headers=headers[USERNAME], data={
        'managers': [NEW_MANAGER], 'attributes': {'isolated': True, 'plugins_write': True},
    })
    assert created.ok, created.text()
    new_id = created.json()['team']['id']
    assert new_id not in (team_id, other_id)
    scope = server.root / 'team_scopes' / new_id / 'scope.json'
    _wait_for(scope.is_file, 'The new team did not receive its own scope.')
    headers[NEW_MANAGER] = login_headers(NEW_MANAGER)
    check_empty = f'test -d "$MRSM_TEAM_SECRET_DIR" && test ! -e "$MRSM_TEAM_SECRET_DIR/{NAME}"'
    run_job('reused-name-credential-check', user=NEW_MANAGER, team='Other', scope=new_id,
            args=['sh', 'eval', check_empty])

    _cli(server, 'delete', NAME)
    assert NAME.encode() not in _cli(server, 'show')
    run_job('deleted-credential-read', expected=False)
    assert not record.exists()
    other_record = record.with_name(other_id)
    assert other_record.is_file()
    retired = context.request.delete(teams + 'Stations/delete', headers=headers[USERNAME])
    assert retired.ok, retired.text()
    assert not other_record.exists()
    audit_log = server.log_path.read_bytes()
    assert all(value not in audit_log for value in (FIRST, FROM_FILE, ROTATED, OTHER_VALUE))
    events = [json.loads(line.split('Team credential audit ', 1)[1]) for line in
              audit_log.decode(errors='replace').splitlines() if 'Team credential audit ' in line]
    assert any(e['actor'] == MANAGER and e['operation'] == 'replace' and e['name'] == NAME
               and e['status'] == 200 for e in events)
    assert any(e['actor'] == MANAGER and e['operation'] == 'delete' and e['status'] == 403 for e in events)
    assert any(e['actor'] == MEMBER and e['team'] == TEAM and e['status'] == 404 for e in events)
    assert any(e['actor'] == MANAGER and e['operation'] == 'list' for e in events)
    assert any(e['actor'] == MANAGER and e['operation'] == 'delete' and e['status'] == 200 for e in events)
