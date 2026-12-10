"""A code-running team member syncs a granted plugin through a browser and a team terminal."""

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import time
from urllib.parse import unquote, urlsplit

import pytest

from tests.console.conftest import PASSWORD, Server, Tab
from tests.console.test_webterm import _focus_terminal, _open_terminal, _wait_for_text

pytestmark = pytest.mark.console
MEMBER = 'gauge-member'
TEAM = 'Gauges'
SOURCE = 'gauge'
SIBLING = 'other_gauge'
HOST_PLUGIN = 'station_gauge'
GRANTED_FETCH = """import os
import uuid

def fetch(pipe, **kwargs):
    from pathlib import Path
    import plugins
    from gauge_units import UNIT
    scope = Path(os.environ['MRSM_VENVS_DIR']).parent
    assert Path(plugins.__file__).resolve() == (scope / 'package/plugins/__init__.py').resolve()
    return [{'id': uuid.uuid4().hex, 'unit': UNIT, 'team': os.environ['MRSM_TEAM_SCOPE']}]
"""
SIBLING_FETCH = """import os
from pathlib import Path

def fetch(pipe, **kwargs):
    Path(os.environ['MRSM_VENVS_DIR'], 'sibling-fetched').touch()
    return [{'id': 'ungranted'}]
"""


def _shot(subject, name):
    directory = os.environ.get('MRSM_TEST_CONSOLE_SHOTS')
    if directory:
        Path(directory).mkdir(parents=True, exist_ok=True)
        subject.screenshot(path=str(Path(directory) / (name + '.png')))


def _pipe_sync(tab, source):
    tab.goto(f'/dash/pipes/plugin:{source}/readings/north?instance=sql:gauges',
             '#pipe-detail-content .pipes-tiles')
    with tab.page.expect_request(lambda request: request.resource_type == 'eventsource') as req:
        tab.page.click('#pipe-action-sync')
    stream = urlsplit(req.value.url).path.split('/')
    assert stream[-1] == 'stream'
    assert tab.page.inner_text('#pipe-action-command') == (
        f'sync pipes -c plugin:{source} -m readings -l north -i sql:gauges'
    )
    tab.page.wait_for_function(
        "document.getElementById('pipe-action-status').textContent === 'finished'", timeout=120000,
    )
    return unquote(stream[-2])


def _job_result(server, name):
    path = server.root / 'jobs' / name / 'properties.json'
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if path.is_file():
            props = json.loads(path.read_text())
            if props.get('result'):
                return props
        time.sleep(0.1)
    pytest.fail(f'Job {name!r} did not record its result within 90 seconds.')


@pytest.fixture
def team_server():
    server = Server('team-sync', native=False, webterm=True, config={
        'api': {'permissions': {'actions': {'non_admin': True},
                                'instances': {'allow_multiple_instances': True,
                                              'allowed_instance_keys': ['sql:*']}}},
        'system': {'api': {'permissions': {'actions': {'non_admin': True}}}},
    })
    # The team terminal needs a short Unix socket path. Reap team temp files on every exit.
    with TemporaryDirectory(prefix='t.', dir='/tmp') as scratch:
        server.env['TMPDIR'] = scratch
        try:
            yield server
        finally:
            server.stop()


def test_team_plugin_sync_from_detail_and_terminal(context, team_server):
    server = team_server
    team_setup = server.python(f"""
import meerschaum as mrsm
from meerschaum.core import User
main = mrsm.get_connector('sql:w7console')
assert main.register_user(User({MEMBER!r}, {PASSWORD!r}, attributes={{'role': 'operator'}}))[0]
settings = {{'isolated': True, 'plugins_write': True, 'plugins': [{SOURCE!r}, {HOST_PLUGIN!r}], 'instance': 'sql:gauges'}}
assert mrsm.Team({TEAM!r}, instance=main, members=[{MEMBER!r}], attributes=settings).register()[0]
print(main.get_team({TEAM!r})['id'])
""")
    assert team_setup.returncode == 0, team_setup.stderr
    team_id = team_setup.stdout.strip().splitlines()[-1]
    scope = server.root / 'team_scopes' / team_id
    # SQLite creates a rollback journal next to the database on each write.
    db = scope / 'cache' / 'gauges.db'
    db.parent.mkdir(parents=True)
    server.env['MRSM_SQL_GAUGES'] = json.dumps(
        {'flavor': 'sqlite', 'database': str(db), 'teams': [TEAM]},
    )
    with closing(sqlite3.connect(db)) as connection:
        for source, code in ((SOURCE, GRANTED_FETCH), (SIBLING, SIBLING_FETCH)):
            package = server.root / 'team_plugins' / source
            package.mkdir(parents=True)
            (package / '__init__.py').write_text(code)

        (server.plugins / (HOST_PLUGIN + '.py')).write_text(GRANTED_FETCH)
        prepared = server.python(f"""
import meerschaum as mrsm
team = mrsm.get_connector('sql:gauges')
for source in ({SOURCE!r}, {SIBLING!r}, {HOST_PLUGIN!r}):
    pipe = mrsm.Pipe('plugin:' + source, 'readings', 'north', instance=team, parameters={{
        'columns': {{'primary': 'id'}}, 'target': source + '_data', 'access': {{'team': {TEAM!r}}},
    }})
    assert team.register_pipe(pipe)[0]
""")
        assert prepared.returncode == 0, prepared.stderr
        server.start()
        version = f'python{sys.version_info.major}.{sys.version_info.minor}'
        for plugin in (SOURCE, HOST_PLUGIN):
            sites = scope / 'venvs' / plugin / 'lib' / version / 'site-packages'
            sites.mkdir(parents=True, exist_ok=True)
            (sites / 'gauge_units.py').write_text("UNIT = 'metres'\n")

        page = context.new_page()
        tab = Tab(page, server.base_url)
        tab.login(MEMBER, PASSWORD, path='/dash')
        job = _pipe_sync(tab, SOURCE)
        props = _job_result(server, job)
        assert (props['owner'], props['team'], props['team_scope']) == (MEMBER, TEAM, team_id)
        assert props['mrsm_team_execution'] is True
        _shot(page.locator('#pipe-action-panel'), 'pipe-detail-sync')
        assert props['result'][0], page.inner_text('#pipe-action-output')

        def rows():
            return connection.execute('SELECT id, unit, team FROM gauge_data ORDER BY id').fetchall()

        first = rows()
        assert len(first) == 1 and first[0][1:] == ('metres', TEAM)
        cookie = next(c['value'] for c in context.cookies() if c['name'] == 'mrsm-session-id')
        terminal = _open_terminal(page, server.base_url, '/webterm/' + cookie)
        _focus_terminal(terminal)
        page.keyboard.type(f'sync pipes -c plugin:{SOURCE} -m readings -l north -i sql:gauges')
        page.keyboard.press('Enter')
        _wait_for_text(terminal, 'Successfully synced pipes', timeout=120000)
        both = rows()
        assert len(both) == 2 and len({r[0] for r in both}) == 2
        assert first[0] in both and all(r[1:] == ('metres', TEAM) for r in both)
        _shot(page, 'team-terminal-sync')

        denied = _pipe_sync(tab, SIBLING)
        props = _job_result(server, denied)
        assert props['mrsm_team_execution'] and props['result'][0] is False
        assert SIBLING in page.inner_text('#pipe-action-output')
        assert not (scope / 'venvs' / 'sibling-fetched').exists()
        assert not connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='other_gauge_data'"
        ).fetchall()

        # The same sandbox protects persistent jobs started outside Dash and host-installed plugins.
        login = context.request.post(server.base_url + '/login',
                                     form={'username': MEMBER, 'password': PASSWORD})
        assert login.ok
        job_name = 'station-readings'
        result = context.request.post(
            server.base_url + '/jobs/' + job_name,
            headers={'Authorization': 'Bearer ' + login.json()['access_token']},
            data=['sync', 'pipes', '-c', 'plugin:' + HOST_PLUGIN, '-m', 'readings',
                  '-l', 'north', '-i', 'sql:gauges'],
        )
        assert result.ok and result.json()[0], result.text()
        props = _job_result(server, job_name)
        assert (props['owner'], props['team_scope'], props['result'][0]) == (MEMBER, team_id, True)
        assert connection.execute('SELECT unit, team FROM station_gauge_data').fetchall() == [
            ('metres', TEAM),
        ]


def test_first_sync_after_plugin_upload(context, team_server):
    server = team_server
    setup = server.python(f"""
import meerschaum as mrsm
from meerschaum.core import User
main = mrsm.get_connector('sql:w7console')
for team, user in [('Gauges', 'gauge-manager'), ('Stations', 'station-manager')]:
    assert main.register_user(User(user, {PASSWORD!r}, attributes={{'role': 'operator'}}))[0]
    settings = {{'isolated': True, 'plugins_write': True, 'plugins': ['baseline']}}
    if team == 'Gauges':
        settings['instance'] = 'sql:gauges'
    assert mrsm.Team(team, instance=main, managers=[user], attributes=settings).register()[0]
print(main.get_team('Gauges')['id'])
""")
    assert setup.returncode == 0, setup.stderr
    team_id = setup.stdout.strip().splitlines()[-1]
    scope = server.root / 'team_scopes' / team_id
    db = scope / 'cache' / 'gauges.db'
    db.parent.mkdir(parents=True)
    server.env['MRSM_SQL_GAUGES'] = json.dumps(
        {'flavor': 'sqlite', 'database': str(db), 'teams': [TEAM]},
    )
    prepared = server.python("""
import meerschaum as mrsm
conn = mrsm.get_connector('sql:gauges')
pipe = mrsm.Pipe('plugin:upload_gauge', 'readings', 'north', instance=conn, parameters={
    'target': 'gauge_sample', 'columns': {'primary': 'id'}, 'access': {'team': 'Gauges'},
})
assert conn.register_pipe(pipe)[0]
""")
    assert prepared.returncode == 0, prepared.stderr
    server.start()
    payload = os.urandom(12).hex()

    def upload(page, user, source, replace=False):
        tab = Tab(page, server.base_url)
        tab.login(user, PASSWORD, path='/dash/plugins')
        page.get_by_role('button', name='New plugin', exact=True).click()
        page.get_by_text('Upload files', exact=True).click()
        assert page.locator('#plugins-new-directory option:enabled').evaluate_all(
            '(options) => options.map(option => option.value)',
        ) == [str(server.root / 'team_plugins')]
        page.locator('#plugins-upload-files input').set_input_files({
            'name': 'upload_gauge.py', 'mimeType': 'text/x-python', 'buffer': source.encode(),
        })
        page.wait_for_function("document.querySelector('#plugins-new-name').value === 'upload_gauge'")
        if replace:
            page.check('#plugins-upload-replace')
        page.click('#plugins-new-upload')
        return tab

    page = context.new_page()
    source = f"def fetch(pipe, **kw):\n    return [{{'id': '{payload}'}}]\n"
    tab = upload(page, 'gauge-manager', source)
    page.wait_for_url('**/upload_gauge**')
    assert (server.root / 'team_plugins' / 'upload_gauge.py').read_text() == source
    assert not (server.plugins / 'upload_gauge.py').exists()
    assert set(json.loads((scope / 'scope.json').read_text())['plugins']) == {'baseline', 'upload_gauge'}
    props = _job_result(server, _pipe_sync(tab, 'upload_gauge'))
    assert (props['owner'], props['team_scope'], props['result'][0]) == ('gauge-manager', team_id, True)
    assert props['team'] == TEAM and props['mrsm_team_execution'] is True
    with closing(sqlite3.connect(db)) as conn:
        assert conn.execute('SELECT id FROM gauge_sample').fetchall() == [(payload,)]
    _shot(page.locator('#pipe-action-panel'), 'first-sync-after-upload')

    with context.browser.new_context() as rival:
        other = rival.new_page()
        upload(other, 'station-manager', "VALUE = 1\n", replace=True)
        other.get_by_text("Plugin 'upload_gauge' is already installed and does not belong to your team.").wait_for()
    records = server.python("""
import meerschaum as mrsm
main = mrsm.get_connector('sql:w7console')
assert main.get_team('Stations')['attributes']['plugins'] == ['baseline']
""")
    assert records.returncode == 0, records.stderr
