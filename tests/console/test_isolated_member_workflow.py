"""
The isolated-member workflow gate: one isolated team member's whole workflow under
the production sandbox mode, on the artifacts a release ships.

A real Main API from the standalone `mrsm` binary runs with the Python API host and the Dash
console, `system.engine.python_team_sandbox: require_sockets`, the web terminal on tmux and team
secrets on a private tmpfs. A non-administrator (a manager of the code-running isolated team
`Gate`, so they may save its secrets) works on the team's dedicated SQLite instance `sql:gate`
through the console (Chromium), their team terminal (the same browser, typing into xterm) and a
local CLI with its own root (`-r` / `-i api:gate`), and the scenario checks one refusal per
surface plus an ungranted plugin. Each step records a named result through
`scripts/ci/isolated_gate.py`, whose `EXPECTED_STEPS` is the manifest the release job verifies:
a missing, skipped or failed step fails the release.

The console's pipe steps follow the terminal's `install required`: the published plugin's
dependency reaches the team's venv only there (a console or terminal install only unpacks).

Opt-in twice: `MRSM_TEST_CONSOLE=1` (the console suite) and `MRSM_TEST_ISOLATED_GATE=1`; the
release job (`.github/workflows/isolated-gate.yaml`) sets both, and then a missing prerequisite
(Landlock, tmux, `sudo` for the secrets mount, Chromium) fails instead of skipping. Results and
synthetic screenshots go to `MRSM_TEST_ISOLATED_GATE_DIR` (default
`~/.cache/mrsm-console-tests/isolated-gate`). All data is synthetic.

    MRSM_TEST_CONSOLE=1 MRSM_TEST_ISOLATED_GATE=1 PYTHONPATH=$(pwd) \
        python -m pytest tests/console/test_isolated_member_workflow.py -v
    python scripts/ci/isolated_gate.py verify \
        --results ~/.cache/mrsm-console-tests/isolated-gate/results.json
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from urllib.parse import unquote, urlsplit
import zipfile

import pytest

from scripts.ci.isolated_gate import Recorder, sha256
from tests.console.conftest import PASSWORD, USERNAME, Server, Tab, base_env, mrsm_binary
from tests.console.test_webterm import _focus_terminal, _open_terminal, _rows

pytestmark = pytest.mark.console

GATE_ENV = 'MRSM_TEST_ISOLATED_GATE'
DIR_ENV = 'MRSM_TEST_ISOLATED_GATE_DIR'
MEMBER = 'gate-member'
TEAM = 'Gate'
INSTANCE = 'sql:gate'
#: Published by the member from the console; its fetch needs `gate_units` in the team's venv.
METER = 'gate_meter'
#: Published by the administrator and granted to the team.
SHARED, TOOL = 'gate_shared', 'gate_tool'
#: The member's own plugins: deleted from the console, published and deleted from the
#: terminal, published and deleted from the local CLI.
SCRATCH, TERMINAL_PLUGIN, CLI_PLUGIN = 'gate_scratch', 'gate_term', 'gate_cli'
#: In the team's plugins directory but never granted to the team.
SIBLING = 'gate_sibling'
DEPENDENCY = 'gate_units'
SECRET_NAME = 'gate_key'
SECRET = b'{\n  "fixture": "synthetic gate credential"\n}\n'
SANDBOXED = 'require_sockets:True:denied'
READINGS = ('readings', 'north')


def _meter_source(wheel: Path) -> str:
    return f'''"""Synthetic readings for the isolated-member workflow gate."""
__version__ = '1.0.0'
required = ['{DEPENDENCY} @ {wheel.as_uri()}']


def _sandbox():
    import sys
    report = getattr(sys, '_mrsm_team_sandbox', None) or {{}}
    if not report:
        return 'none'
    return f"{{report.get('mode')}}:{{report.get('enforced')}}:{{report.get('canary')}}"


def fetch(pipe, **kwargs):
    import hashlib
    import os
    import uuid
    if pipe.metric_key == 'secret':
        import meerschaum as mrsm
        path = mrsm.get_team_secret_path({SECRET_NAME!r})
        with open(path, 'rb') as stream:
            digest = hashlib.sha256(stream.read()).hexdigest()
        return [{{'id': digest, 'sandbox': _sandbox()}}]
    from {DEPENDENCY} import UNIT
    return [{{
        'id': uuid.uuid4().hex, 'unit': UNIT, 'sandbox': _sandbox(),
        'scope': os.environ.get('MRSM_TEAM_SCOPE') or 'local',
    }}]
'''


def _simple_source(name: str, marker: Path | None = None) -> str:
    touch = (f"    open({str(marker)!r}, 'w').write('ran')\n" if marker else '')
    return (
        f'"""Synthetic gate plugin {name}."""\n__version__ = \'1.0.0\'\n\n\n'
        f"def fetch(pipe, **kwargs):\n{touch}    return [{{'id': {name!r}}}]\n"
    )


def _dependency_wheel(directory: Path) -> Path:
    """A pure-Python wheel the team's venv installs from a file (no package index)."""
    directory.mkdir(parents=True, exist_ok=True)
    dist = f'{DEPENDENCY}-1.0.0'
    path = directory / f'{dist}-py3-none-any.whl'
    files = {
        f'{DEPENDENCY}.py': "UNIT = 'metres'\n",
        f'{dist}.dist-info/METADATA': f'Metadata-Version: 2.1\nName: {DEPENDENCY}\nVersion: 1.0.0\n',
        f'{dist}.dist-info/WHEEL': 'Wheel-Version: 1.0\nGenerator: gate\nRoot-Is-Purelib: true\nTag: py3-none-any\n',
    }
    import base64
    record = []
    with zipfile.ZipFile(path, 'w') as archive:
        for name, text in files.items():
            data = text.encode()
            archive.writestr(name, data)
            digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b'=').decode()
            record.append(f'{name},sha256={digest},{len(data)}')
        record.append(f'{dist}.dist-info/RECORD,,')
        archive.writestr(f'{dist}.dist-info/RECORD', '\n'.join(record) + '\n')
    return path


def _gate_dir() -> Path:
    return Path(os.environ.get(DIR_ENV) or (Path.home() / '.cache' / 'mrsm-console-tests' / 'isolated-gate'))


def _shot(subject, name: str) -> None:
    """A synthetic screenshot for the release evidence (never in the repository)."""
    directory = _gate_dir() / 'screenshots'
    directory.mkdir(parents=True, exist_ok=True)
    subject.screenshot(path=str(directory / (name + '.png')))


def _require(condition: bool, message: str) -> None:
    """In the gate a missing prerequisite fails; elsewhere the scenario is skipped."""
    if condition:
        return
    if os.environ.get(GATE_ENV) == '1':
        pytest.fail(f'The isolated-member workflow gate cannot run: {message}')
    pytest.skip(message)


def _landlock() -> bool:
    try:
        return 'landlock' in Path('/sys/kernel/security/lsm').read_text()
    except OSError:
        return False


def _wait_for(check, message: str, timeout: float = 90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.25)
    pytest.fail(message)


def _job_result(server: Server, name: str) -> dict:
    path = server.root / 'jobs' / name / 'properties.json'

    def finished():
        if path.is_file():
            props = json.loads(path.read_text())
            return props if props.get('result') else None
        return None

    return _wait_for(finished, f'Job {name!r} did not record its result.', timeout=180)


def _wait_text(page, selector: str, text: str, timeout: int = 60000) -> None:
    page.wait_for_function(
        "([selector, text]) => { const el = document.querySelector(selector); "
        "return !!el && el.innerText.includes(text); }",
        arg=[selector, text], timeout=timeout,
    )


def _plugin_row(page, name: str, table: str = 'repository-plugins-table'):
    """The row of the plugin `name` on the Plugins page."""
    return page.locator(f'#{table} tbody tr').filter(has=page.locator(f'a:text-is("{name}")'))


def _row_menu_items(page, name: str) -> list[str]:
    """What the `⋮` menu of a repository plugin's row offers."""
    row = _plugin_row(page, name)
    row.locator('.mrsm-row-menu > button').click(timeout=30000)
    items = row.locator('.dropdown-menu.show .dropdown-item').all_inner_texts()
    page.keyboard.press('Escape')
    row.locator('.dropdown-menu.show').wait_for(state='detached')
    return items


def _plugin_run_result(page, *prefixes: str) -> str:
    page.wait_for_function(
        "(prefixes) => { const el = document.querySelector('#plugins-run-alert'); "
        "return !!el && prefixes.some(prefix => el.innerText.startsWith(prefix)); }",
        arg=list(prefixes), timeout=240000,
    )
    return page.inner_text('#plugins-run-alert')


def _pipe_sync(tab: Tab, connector: str, metric: str, location: str | None) -> str:
    """Sync a pipe from its detail page; the job's name."""
    path = f'/dash/pipes/{connector}/{metric}' + (f'/{location}' if location else '')
    tab.goto(path + f'?instance={INSTANCE}', '#pipe-detail-content .pipes-tiles')
    with tab.page.expect_request(lambda request: request.resource_type == 'eventsource') as req:
        tab.page.click('#pipe-action-sync')
    stream = urlsplit(req.value.url).path.split('/')
    assert stream[-1] == 'stream', req.value.url
    tab.page.wait_for_function(
        "document.getElementById('pipe-action-status').textContent === 'finished'", timeout=180000,
    )
    return unquote(stream[-2])


class Terminal:
    """The member's team terminal in a browser tab (`/webterm/<session>`)."""

    def __init__(self, page, server: Server, session: str):
        self.page = page
        self.server = server
        self.session = session
        self.frame = None

    def open(self) -> None:
        self.frame = _open_terminal(self.page, self.server.base_url, '/webterm/' + self.session)
        # The shell's prompt (`[ user@instance ] ➤`) is painted once it reads input.
        try:
            self.frame.wait_for_function(
                "document.querySelector('.xterm-rows').innerText.includes('\u27a4')", timeout=120000,
            )
        except Exception:
            pytest.fail(f'The team terminal never reached its prompt:\n{_rows(self.frame)}')

    def run(self, line: str, *answers: str, timeout: int = 240000) -> str:
        """Type `line`, wait until any of `answers` is painted, and return the screen."""
        assert not any(answer in _rows(self.frame) for answer in answers), _rows(self.frame)
        _focus_terminal(self.frame)
        self.page.keyboard.type(line)
        self.page.keyboard.press('Enter')
        try:
            self.frame.wait_for_function(
                "(answers) => { const rows = document.querySelector('.xterm-rows').innerText; "
                "return answers.some(answer => rows.includes(answer)); }",
                arg=list(answers), timeout=timeout,
            )
        except Exception as error:
            raise AssertionError(f'{line!r}: none of {answers} painted ({error}):\n{_rows(self.frame)}') from None
        screen = _rows(self.frame)
        assert '7701' not in screen, screen
        return screen

    def clear(self) -> None:
        _focus_terminal(self.frame)
        self.page.keyboard.press('Control+l')
        time.sleep(0.5)


@pytest.fixture
def gate():
    _require(os.environ.get(GATE_ENV) == '1',
             f'the isolated-member workflow gate runs in its release job ({GATE_ENV}=1)')
    _require(sys.platform.startswith('linux') and _landlock(), 'the team sandbox needs Linux with Landlock')
    _require(shutil.which('tmux') is not None, 'the team terminal needs tmux')
    _require(subprocess.run(['sudo', '-n', '/usr/bin/unshare', '--mount', 'true'],
                            capture_output=True).returncode == 0,
             'team secrets need `sudo -n /usr/bin/unshare` for their private tmpfs')
    server = Server('isolated-gate', native=False, webterm=True, config={
        'api': {'permissions': {'actions': {'non_admin': True},
                                'instances': {'allow_multiple_instances': True,
                                              'allowed_instance_keys': ['sql:*']}}},
        'system': {'api': {'permissions': {'actions': {'non_admin': True}}},
                   'engine': {'python_team_sandbox': 'require_sockets'}},
    })
    directory = _gate_dir()
    shutil.rmtree(directory, ignore_errors=True)
    # The team terminal needs a short Unix socket path; team temporary files go with it.
    with TemporaryDirectory(prefix='g.', dir='/tmp') as scratch:
        server.env['TMPDIR'] = scratch
        server.scratch = Path(scratch)
        try:
            yield server
        finally:
            for socket in Path(scratch).rglob('*.sock'):
                subprocess.run(['tmux', '-S', str(socket), 'kill-server'], capture_output=True,
                               env={k: v for k, v in os.environ.items() if k not in ('TMUX', 'TMUX_PANE')})
            server.stop()


def _launcher(server: Server) -> tuple:
    """Start the API in a private mount namespace with the team secrets' tmpfs (as production)."""
    key = server.root / 'api' / 'team-secrets' / 'master.key'
    key.parent.mkdir(parents=True, mode=0o700)
    with key.open('xb') as stream:
        os.fchmod(stream.fileno(), 0o600)
        stream.write(os.urandom(32))
    mount = server.root / 'api' / 'team-secret-runtime'
    mount.mkdir(mode=0o700)
    return (
        'sudo', '-n', '/usr/bin/unshare', '--mount', '--propagation', 'private',
        '/bin/sh', '-ec',
        '/usr/bin/mount -t tmpfs -o "mode=0700,nodev,nosuid,noexec,uid=$2,gid=$3" tmpfs "$1"; '
        'uid=$2; gid=$3; shift 3; exec /usr/bin/setpriv --reuid "$uid" --regid "$gid" '
        '--clear-groups -- /usr/bin/env -i "$@"',
        'gate-fixture', str(mount), str(os.getuid()), str(os.getgid()),
        *(key + '=' + value for key, value in server.env.items()
          if key.startswith(('MRSM_', 'PYTHON')) or key in ('HOME', 'PATH', 'TMPDIR', 'LANG')),
    )


def _python(server: Server, code: str) -> str:
    result = server.python(code)
    assert result.returncode == 0, result.stderr[-3000:]
    return result.stdout


def _owners(server: Server, *names: str) -> dict:
    out = _python(server, (
        "import json\nimport meerschaum as mrsm\nfrom meerschaum.core import Plugin\n"
        "conn = mrsm.get_connector('sql:w7console')\n"
        f"print('JSON:' + json.dumps({{n: conn.get_plugin_username(Plugin(n)) for n in {list(names)!r}}}))\n"
    ))
    return json.loads(out.split('JSON:', 1)[1].strip().splitlines()[0])


def _team_plugins(server: Server) -> list:
    out = _python(server, (
        "import json\nimport meerschaum as mrsm\n"
        f"team = mrsm.get_connector('sql:w7console').get_team({TEAM!r})\n"
        "print('JSON:' + json.dumps(team['attributes'].get('plugins', [])))\n"
    ))
    return json.loads(out.split('JSON:', 1)[1].strip().splitlines()[0])


def _publish_cli(server: Server, user: str, name: str, source: str) -> None:
    """Publish `name` to the server as `user` from a staging directory (setup only)."""
    staging = server.root / 'staging' / user / name
    staging.mkdir(parents=True)
    (staging / f'{name}.py').write_text(source)
    published = subprocess.run(
        [str(mrsm_binary()), 'register', 'plugins', name, '-r', 'api:gatesetup',
         '--yes', '--noask', '--nopretty'],
        env={**server.env, 'MRSM_PLUGINS_DIR': str(staging),
             'MRSM_API_GATESETUP': f'http://{user}:{PASSWORD}@127.0.0.1:{server.port}'},
        cwd=str(server.root), capture_output=True, text=True, timeout=300, stdin=subprocess.DEVNULL,
    )
    assert published.returncode == 0, published.stdout[-2000:] + published.stderr[-2000:]


def _rows_of(db: Path, table: str) -> list:
    with sqlite3.connect(db) as connection:
        found = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchall()
        if not found:
            return []
        connection.row_factory = sqlite3.Row
        return [dict(row) for row in connection.execute(f'SELECT * FROM "{table}"')]


def _upload(tab: Tab, name: str, source: str) -> None:
    """Upload a single-file plugin from the console's New plugin form (team-owned)."""
    page = tab.page
    tab.goto('/dash/plugins')
    page.get_by_role('button', name='New plugin', exact=True).click(timeout=30000)
    page.get_by_text('Upload files', exact=True).click()
    page.locator('#plugins-upload-files input').set_input_files({
        'name': f'{name}.py', 'mimeType': 'text/x-python', 'buffer': source.encode(),
    })
    page.wait_for_function(f"document.querySelector('#plugins-new-name').value === {name!r}")
    page.click('#plugins-new-upload')
    page.wait_for_url(f'**/{name}**', timeout=60000)


def _new_job(tab: Tab, name: str, connector: str, metric: str) -> None:
    """Create a job that syncs once from the console's New job form."""
    page = tab.page
    tab.goto('/dash/jobs', '#jobs-new-button')
    page.click('#jobs-new-button')
    page.wait_for_selector('.modal.show #new-job-action', timeout=15000)
    page.click('#new-job-modal label:text-is("Once")')
    for dropdown, value in (('new-job-connector-keys', connector), ('new-job-metric-keys', metric)):
        page.click(f'#{dropdown}')
        page.locator('[role=option]', has_text=value).first.click()
        page.click('#new-job-modal .modal-title')
        page.wait_for_selector('[role=option]', state='detached', timeout=15000)
    page.fill('#new-job-name', name)
    page.press('#new-job-name', 'Tab')
    _wait_text(page, '#new-job-preview', f'-m {metric}')
    preview = page.inner_text('#new-job-preview')
    assert INSTANCE in preview and f'-c {connector}' in preview, preview
    page.click('#new-job-create-button')
    page.wait_for_selector('#new-job-modal.show', state='detached', timeout=30000)
    _wait_text(page, '#jobs-alert-div', f"Created job '{name}'.")


def _cli(env: dict, *args: str, timeout: int = 300) -> subprocess.CompletedProcess:
    return subprocess.run(
        [str(mrsm_binary()), *args], env=env, cwd=env['MRSM_ROOT_DIR'], capture_output=True,
        text=True, timeout=timeout, stdin=subprocess.DEVNULL,
    )


def test_isolated_member_workflow(gate, browser):
    server = gate
    record = Recorder(_gate_dir() / 'results.json', artifacts={
        'binary': str(mrsm_binary()), 'binary_sha256': sha256(mrsm_binary()),
    })

    ### Setup: the team, its instance, the administrator's granted plugins, the member's own.
    with record.step('setup.require_sockets_sandbox') as step:
        created = _python(server, f"""
import meerschaum as mrsm
from meerschaum.core import User
main = mrsm.get_connector('sql:w7console')
assert main.register_user(User({MEMBER!r}, {PASSWORD!r}, attributes={{'role': 'operator'}}))[0]
settings = {{'isolated': True, 'plugins_write': True, 'plugins': [{SHARED!r}, {TOOL!r}],
             'instance': {INSTANCE!r}}}
assert mrsm.Team({TEAM!r}, instance=main, managers=[{MEMBER!r}], attributes=settings).register()[0]
print('TEAM:' + str(main.get_team({TEAM!r})['id']))
""")
        team_id = created.split('TEAM:', 1)[1].strip().splitlines()[0]
        scope = server.root / 'team_scopes' / team_id
        db = scope / 'cache' / 'gate.db'
        db.parent.mkdir(parents=True)
        wheel = _dependency_wheel(scope / 'cache' / 'wheels')
        server.env['MRSM_SQL_GATE'] = json.dumps({'flavor': 'sqlite', 'database': str(db), 'teams': [TEAM]})
        sibling_marker = server.scratch / 'sibling-ran'
        (server.root / 'team_plugins').mkdir(mode=0o700)
        (server.root / 'team_plugins' / f'{SIBLING}.py').write_text(_simple_source(SIBLING, sibling_marker))
        _python(server, f"""
import meerschaum as mrsm
team = mrsm.get_connector({INSTANCE!r})
for connector, metric, location, target in (
    ('plugin:{METER}', 'secret', None, 'gate_secret_digests'),
    ('plugin:{SIBLING}', 'readings', None, 'gate_sibling_data'),
):
    pipe = mrsm.Pipe(connector, metric, location, instance=team, parameters={{
        'columns': {{'primary': 'id'}}, 'target': target, 'access': {{'team': {TEAM!r}}},
    }})
    assert team.register_pipe(pipe)[0]
""")
        server.start(_launcher(server))
        extension = _python(server, "from meerschaum import _core\nprint('EXT:' + _core.EXTENSION_PATH)")
        record.record['artifacts']['extension_sha256'] = sha256(Path(extension.split('EXT:', 1)[1].strip()))
        record._write()
        for name in (SHARED, TOOL):
            _publish_cli(server, USERNAME, name, _simple_source(name))
        _publish_cli(server, MEMBER, SCRATCH, _simple_source(SCRATCH))
        assert _owners(server, SHARED, TOOL, SCRATCH) == {SHARED: USERNAME, TOOL: USERNAME, SCRATCH: MEMBER}
        config = json.loads(server.env['MRSM_CONFIG'])
        assert config['system']['engine']['python_team_sandbox'] == 'require_sockets'
        step.note(team_id=team_id, landlock=True, tmux=shutil.which('tmux'))

    context = browser.new_context(viewport={'width': 1280, 'height': 900})
    try:
        page = context.new_page()
        tab = Tab(page, server.base_url)
        tab.login(MEMBER, PASSWORD, path='/dash/plugins')
        session = next(c['value'] for c in context.cookies() if c['name'] == 'mrsm-session-id')

        ### Console.
        with record.step('console.publish_plugin_with_dependency'):
            _upload(tab, METER, _meter_source(wheel))
            assert (server.root / 'team_plugins' / f'{METER}.py').is_file()
            assert not (server.plugins / f'{METER}.py').exists()
            tab.goto(f'/dash/plugins/installed/{METER}', '#plugin-publish-open')
            page.click('#plugin-publish-open')
            page.locator('#plugin-publish-modal').wait_for()
            page.select_option('#plugin-publish-repository', '__this_server__')
            page.wait_for_function("!document.querySelector('#plugin-publish-submit')?.disabled", timeout=30000)
            page.click('#plugin-publish-submit')
            page.get_by_text(f"Published '{METER}' to this server.", exact=True).wait_for(timeout=60000)
            _shot(page.locator('#plugin-publish-modal .modal-content'), 'console-publish')
            assert _owners(server, METER) == {METER: MEMBER}
            assert METER in _team_plugins(server)

        with record.step('console.publisher_on_own_and_shared_plugins'):
            tab.goto('/dash/plugins?tab=repository', '#repository-plugins-table')
            for name, owner in ((METER, MEMBER), (SCRATCH, MEMBER), (SHARED, USERNAME), (TOOL, USERNAME)):
                row = _plugin_row(page, name)
                row.wait_for(timeout=30000)
                assert row.locator('.plugin-publisher').inner_text().strip().endswith(owner), name
            assert 'Delete' in _row_menu_items(page, METER)
            _shot(page, 'console-plugin-repository')

        with record.step('console.install_granted_plugin'):
            _plugin_row(page, SHARED).get_by_role('button', name='Install', exact=True).click()
            result = _plugin_run_result(page, 'Installed plugin', 'Failed to install plugin')
            assert result.startswith(f"Installed plugin '{SHARED}'."), result
            assert 'sandbox probe' not in result
            assert (server.root / 'team_plugins' / SHARED).exists() or (
                server.root / 'team_plugins' / f'{SHARED}.py').exists()

        with record.step('console.reinstall_granted_plugin'):
            tab.goto('/dash/plugins?tab=repository', '#repository-plugins-table')
            _plugin_row(page, SHARED).get_by_text('Installed', exact=True).wait_for(timeout=30000)
            assert 'Reinstall' in _row_menu_items(page, SHARED)
            _plugin_row(page, SHARED).locator('.mrsm-row-menu > button').click()
            page.locator('.dropdown-menu.show .dropdown-item:text-is("Reinstall")').click()
            result = _plugin_run_result(page, 'Reinstalled plugin', 'Failed to reinstall plugin')
            assert result.startswith(f"Reinstalled plugin '{SHARED}'."), result

        with record.step('console.uninstall_granted_plugin'):
            tab.goto('/dash/plugins', '#installed-plugins-table')
            _plugin_row(page, SHARED, 'installed-plugins-table').locator('.mrsm-row-menu > button').click()
            page.locator('.dropdown-menu.show .dropdown-item:text-is("Uninstall")').click()
            page.wait_for_selector('.modal.show #plugins-uninstall-confirm', timeout=15000)
            page.click('#plugins-uninstall-confirm')
            result = _plugin_run_result(page, 'Uninstalled plugin', 'Failed to uninstall plugin')
            assert result.startswith(f"Uninstalled plugin '{SHARED}'."), result
            _wait_for(lambda: SHARED not in _team_plugins(server), 'The uninstalled plugin is still granted.')
            _shot(page, 'console-uninstall')

        with record.step('console.delete_owned_plugin'):
            tab.goto('/dash/plugins?tab=repository', '#repository-plugins-table')
            _plugin_row(page, SCRATCH).locator('.mrsm-row-menu > button').click()
            page.locator('.dropdown-menu.show .dropdown-item:text-is("Delete")').click()
            page.wait_for_selector('.modal.show #plugins-delete-confirm', timeout=15000)
            page.click('#plugins-delete-confirm')
            page.wait_for_selector('.modal.show', state='detached', timeout=15000)
            _wait_text(page, '#plugins-alert-div', f"Successfully deleted plugin '{SCRATCH}'.")
            assert _owners(server, SCRATCH) == {SCRATCH: None}

        with record.step('negative.console_no_delete_on_another_owners_plugin'):
            tab.goto(f'/dash/plugins/{TOOL}', '.plugin-detail')
            page.locator(f'h1:text-is("{TOOL}")').wait_for(timeout=30000)
            assert page.locator('.plugin-description-editor').count() == 0
            tab.goto('/dash/plugins?tab=repository', '#repository-plugins-table')
            assert 'Delete' not in _row_menu_items(page, TOOL)

        with record.step('negative.console_forged_delete_refused'):
            page.evaluate(f"dash_clientside.set_props('plugins-delete-target', {{data: {TOOL!r}}})")
            page.evaluate("dash_clientside.set_props('plugins-delete-confirm', {n_clicks: 99})")
            _wait_text(page, '#plugins-alert-div', f"User '{MEMBER}' cannot delete plugin '{TOOL}'.")
            assert _owners(server, TOOL) == {TOOL: USERNAME}
            _shot(page, 'console-forged-delete-refused')

        ### Team terminal: install a granted plugin, then the published plugin's requirements.
        terminal_page = context.new_page()
        Tab(terminal_page, server.base_url)  # Its screenshot and timelines if a step fails.
        terminal = Terminal(terminal_page, server, session)
        with record.step('terminal.install_granted_plugin'):
            terminal.open()
            screen = terminal.run(f'install plugins {TOOL}', 'Reopen the terminal', f"Failed")
            assert f"Installed plugin '{TOOL}'" in screen, screen
            assert (server.root / 'team_plugins' / TOOL).exists() or (
                server.root / 'team_plugins' / f'{TOOL}.py').exists()
            terminal.open()
            screen = terminal.run('show plugins', TOOL, timeout=120000)
            assert METER in screen, screen

        with record.step('terminal.install_required'):
            terminal.clear()
            terminal.run(f'install required {METER}', 'Successfully', 'Failed', timeout=300000)
            screen = _rows(terminal.frame)
            assert 'Failed' not in screen, screen
            sites = list((scope / 'venvs' / METER).rglob(f'{DEPENDENCY}.py'))
            assert sites, screen
            _shot(terminal_page, 'terminal-install-required')

        ### Console: a pipe of the published plugin, synced from its page; a job; a secret.
        target = 'gate_readings'
        with record.step('console.register_pipe'):
            tab.goto('/dash/pipes/new', '#new-pipe-connector')
            page.fill('#new-pipe-connector', f'plugin:{METER}')
            page.fill('#new-pipe-metric', READINGS[0])
            page.fill('#new-pipe-location-key', READINGS[1])
            page.select_option('#new-pipe-instance', INSTANCE)
            page.evaluate(
                """(text) => {
                    const el = document.getElementById('new-pipe-parameters');
                    (el.classList.contains('ace_editor') ? el : el.querySelector('.ace_editor')).env.editor.setValue(text, -1);
                }""",
                json.dumps({'target': target}),
            )
            page.fill('#new-pipe-id', 'id')
            page.click('#new-pipe-register')
            page.wait_for_selector('#pipe-detail-title', timeout=60000)
            registered = _python(server, f"""
import json
import meerschaum as mrsm
pipe = mrsm.Pipe('plugin:{METER}', {READINGS[0]!r}, {READINGS[1]!r}, instance={INSTANCE!r})
print('JSON:' + json.dumps({{'id': pipe.id, 'target': pipe.target, 'access': pipe.parameters.get('access')}}))
""")
            meta = json.loads(registered.split('JSON:', 1)[1].strip().splitlines()[0])
            assert meta['id'] is not None and meta['target'] == target, meta

        with record.step('console.sync_from_detail_page') as step:
            job = _pipe_sync(tab, f'plugin:{METER}', *READINGS)
            props = _job_result(server, job)
            assert props['result'][0], page.inner_text('#pipe-action-output')
            assert (props['owner'], props['team'], props['team_scope']) == (MEMBER, TEAM, team_id)
            assert props['mrsm_team_execution'] is True
            rows = _rows_of(db, target)
            assert len(rows) == 1 and rows[0]['unit'] == 'metres', rows
            assert (rows[0]['sandbox'], rows[0]['scope']) == (SANDBOXED, TEAM), rows
            _shot(page.locator('#pipe-action-panel'), 'console-detail-sync')
            step.note(job=job, rows=len(rows))

        with record.step('console.job_completes_in_team_sandbox') as step:
            name = 'gate-readings-once'
            _new_job(tab, name, f'plugin:{METER}', READINGS[0])
            props = _job_result(server, name)
            assert props['result'][0], props['result']
            assert (props['owner'], props['team'], props['team_scope']) == (MEMBER, TEAM, team_id)
            assert props['mrsm_team_execution'] is True
            rows = _rows_of(db, target)
            assert len(rows) == 2 and len({row['id'] for row in rows}) == 2, rows
            assert all((row['sandbox'], row['scope']) == (SANDBOXED, TEAM) for row in rows), rows
            _shot(page, 'console-job')
            step.note(job=name, rows=len(rows))

        with record.step('console.team_secret_reaches_job') as step:
            tab.goto('/dash/teams', '#teams-table')
            row = page.locator('#teams-table tr').filter(has=page.get_by_text(TEAM, exact=True))
            row.locator('.dropdown-toggle').click()
            row.get_by_text('Secrets', exact=True).click()
            form = page.locator('#team-secret-dialog')
            form.get_by_label('Secret name').fill(SECRET_NAME)
            form.get_by_label('Credential file').set_input_files({
                'name': 'gate.json', 'mimeType': 'application/json', 'buffer': SECRET,
            })
            form.get_by_role('button', name='Save').click()
            form.get_by_text('Credential saved.', exact=True).wait_for(timeout=30000)
            _shot(form, 'console-team-secret-saved')
            form.get_by_role('button', name='Close').click()
            name = 'gate-secret-check'
            _new_job(tab, name, f'plugin:{METER}', 'secret')
            props = _job_result(server, name)
            assert props['result'][0], props['result']
            assert (props['owner'], props['team_scope']) == (MEMBER, team_id)
            digests = _rows_of(db, 'gate_secret_digests')
            assert [(row['id'], row['sandbox']) for row in digests] == [
                (hashlib.sha256(SECRET).hexdigest(), SANDBOXED),
            ], digests
            step.note(job=name, secret_digest=digests[0]['id'])

        ### Team terminal: the same pipe, an independent write; publish and delete; a refusal.
        with record.step('terminal.sync_pipe'):
            terminal.open()
            terminal.run(f'sync pipes -c plugin:{METER} -m {READINGS[0]} -l {READINGS[1]} -i {INSTANCE}',
                         'Successfully synced pipes', 'Failed to sync')
            rows = _rows_of(db, target)
            assert len(rows) == 3 and len({row['id'] for row in rows}) == 3, rows
            assert all((row['sandbox'], row['scope']) == (SANDBOXED, TEAM) for row in rows), rows
            _shot(terminal_page, 'terminal-sync')

        with record.step('terminal.publish_from_team_directory'):
            _upload(tab, TERMINAL_PLUGIN, _simple_source(TERMINAL_PLUGIN))
            assert (server.root / 'team_plugins' / f'{TERMINAL_PLUGIN}.py').is_file()
            assert _owners(server, TERMINAL_PLUGIN) == {TERMINAL_PLUGIN: None}
            terminal.open()
            terminal.run(f'register plugins {TERMINAL_PLUGIN} --noask',
                         f"Published plugin '{TERMINAL_PLUGIN}' to this server.", 'cannot', 'Failed')
            assert f"Published plugin '{TERMINAL_PLUGIN}'" in _rows(terminal.frame)
            assert _owners(server, TERMINAL_PLUGIN) == {TERMINAL_PLUGIN: MEMBER}
            _shot(terminal_page, 'terminal-publish')

        with record.step('terminal.delete_published_plugin'):
            terminal.run(f'delete plugins {TERMINAL_PLUGIN} -y',
                         f"Deleted plugin '{TERMINAL_PLUGIN}'", 'cannot delete', 'Failed')
            assert f"Deleted plugin '{TERMINAL_PLUGIN}'" in _rows(terminal.frame)
            assert _owners(server, TERMINAL_PLUGIN) == {TERMINAL_PLUGIN: None}

        with record.step('negative.terminal_delete_another_owners_plugin_refused'):
            terminal.run(f'delete plugins {TOOL} -y', f"cannot delete plugin '{TOOL}'", f"Deleted plugin '{TOOL}'")
            assert f"Deleted plugin '{TOOL}'" not in _rows(terminal.frame)
            assert _owners(server, TOOL) == {TOOL: USERNAME}
            _shot(terminal_page, 'terminal-delete-refused')
        terminal_page.close()

        ### The member's local CLI, with its own root.
        local_root = server.scratch / 'local-root'
        local_plugins = server.scratch / 'local-plugins'
        local_root.mkdir()
        local_plugins.mkdir()
        local = base_env(local_root, local_plugins)
        local['MRSM_API_GATE'] = f'http://{MEMBER}:{PASSWORD}@127.0.0.1:{server.port}'
        (local_plugins / f'{CLI_PLUGIN}.py').write_text(_simple_source(CLI_PLUGIN))

        with record.step('cli.publish_plugin'):
            published = _cli(local, 'register', 'plugins', CLI_PLUGIN, '-r', 'api:gate', '--yes', '--noask')
            assert published.returncode == 0, published.stdout[-3000:] + published.stderr[-3000:]
            assert _owners(server, CLI_PLUGIN) == {CLI_PLUGIN: MEMBER}
            assert CLI_PLUGIN in _team_plugins(server)

        with record.step('cli.delete_plugin'):
            deleted = _cli(local, 'delete', 'plugins', CLI_PLUGIN, '-r', 'api:gate', '-y', '--noask')
            assert deleted.returncode == 0, deleted.stdout[-3000:] + deleted.stderr[-3000:]
            assert _owners(server, CLI_PLUGIN) == {CLI_PLUGIN: None}

        with record.step('negative.cli_delete_another_owners_plugin_refused'):
            refused = _cli(local, 'delete', 'plugins', TOOL, '-r', 'api:gate', '-y', '--noask')
            said = refused.stdout + refused.stderr
            assert f"cannot delete plugin '{TOOL}'" in said, said[-3000:]
            assert _owners(server, TOOL) == {TOOL: USERNAME}

        with record.step('cli.sync_pipe') as step:
            installed = _cli(local, 'install', 'plugins', METER, '-r', 'api:gate', '--yes', '--noask')
            assert installed.returncode == 0, installed.stdout[-3000:] + installed.stderr[-3000:]
            required = _cli(local, 'install', 'required', METER, '--yes', '--noask')
            assert required.returncode == 0, required.stdout[-3000:] + required.stderr[-3000:]
            synced = _cli(local, 'sync', 'pipes', '-c', f'plugin:{METER}', '-m', READINGS[0],
                          '-l', READINGS[1], '-i', 'api:gate')
            said = synced.stdout + synced.stderr
            assert synced.returncode == 0 and 'Successfully synced' in said, said[-3000:]
            rows = _rows_of(db, target)
            assert len(rows) == 4 and len({row['id'] for row in rows}) == 4, rows
            assert sorted(row['scope'] for row in rows) == sorted(['local', TEAM, TEAM, TEAM]), rows
            step.note(rows=len(rows))

        ### An ungranted plugin in the team's plugins directory neither runs nor writes.
        with record.step('negative.ungranted_plugin_cannot_run_or_write'):
            job = _pipe_sync(tab, f'plugin:{SIBLING}', 'readings', None)
            props = _job_result(server, job)
            assert props['mrsm_team_execution'] and props['result'][0] is False, props['result']
            assert SIBLING in page.inner_text('#pipe-action-output')
            assert not sibling_marker.exists()
            assert _rows_of(db, 'gate_sibling_data') == []
            _shot(page.locator('#pipe-action-panel'), 'negative-ungranted')
        assert tab.errors == [], tab.errors
    finally:
        context.close()
    assert record.missing() == [], record.missing()
