"""Dashboard Exec and Manage actions, the embedded terminal and its disabled state."""

import json

import pytest

from tests.console._page_interactions import SETUP_PIPES, _errors, _wait_text
from tests.console.conftest import Tab

pytestmark = pytest.mark.console

ROWCOUNT = (
    "import meerschaum as mrsm\n"
    "print(mrsm.Pipe('sql:w7console', 'w7parent', instance='sql:w7console').get_rowcount())"
)


@pytest.mark.smoke
def test_exec_runs_once_in_existing_terminal(webterm_server, context):
    from tests.console.test_webterm import _open_terminal, _rows, _wait_for_text
    server = webterm_server
    page = context.new_page()
    from tests.console.conftest import Tab
    tab = Tab(page, server.base_url)
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    frame = _open_terminal(page, server.base_url, '/dash/terminal')
    frame.wait_for_function('window.terminal.session.idle === true')
    frame_identity = frame.evaluate('window._rc6Identity = Math.random()')
    requests = []
    page.on('request', lambda request: requests.append(request.url))
    page.click('#go-button')
    page.wait_for_function("() => { const id = window._mrsmExecSubmitted; const frame = document.getElementById('webterm-iframe'); return !!(id && frame?.contentWindow?.terminal?.session.requests.has(id)); }")
    acknowledgment = page.evaluate("document.getElementById('webterm-iframe').contentWindow.terminal.session.requests.get(window._mrsmExecSubmitted)")
    assert acknowledgment['accepted'], acknowledgment
    ### An accepted command adds no status line above the terminal (it would push it down).
    assert page.inner_text('#terminal-exec-status') == ''
    _wait_for_text(frame, 'w7parent')
    frame.wait_for_function('window.terminal.session.idle === true')
    assert frame.evaluate('window._rc6Identity') == frame_identity
    assert page.locator('#webterm-div').is_visible()
    assert not page.locator('#exec-div').is_visible()
    assert not any(url.endswith('/execute') for url in requests)
    # Duplicate delivery is acknowledged without typing another command.
    store = page.evaluate("window._mrsmExecSubmitted")
    before = _rows(frame).count('show pipes')
    page.evaluate("id => document.getElementById('webterm-iframe').contentWindow.postMessage({action:'__EXEC', request_id:id, command:'show pipes'}, location.origin)", store)
    page.wait_for_timeout(200)
    assert _rows(frame).count('show pipes') == before
    frame.evaluate("window.terminal.term.input('unfinished')")
    page.click('#go-button')
    _wait_text(page, '#terminal-exec-status', 'unfinished input')
    assert frame.evaluate('window._rc6Identity') == frame_identity
    frame.evaluate("window.terminal.term.input('\\x15\\r')")
    assert _errors(tab) == [], _errors(tab)
    page.close()


def test_exec_preserves_input_typed_while_readiness_is_in_flight(webterm_server, context):
    import time
    from tests.console.test_webterm import _open_terminal, _rows
    from tests.console.conftest import Tab
    started = time.time()
    page = context.new_page()
    tab = Tab(page, webterm_server.base_url)
    tab.login()
    frame = _open_terminal(page, webterm_server.base_url, '/dash/terminal')
    frame.wait_for_function('window.terminal.session.idle && !window.terminal.session.lineDirty')
    frame.evaluate("""() => {
        const socket = terminal.socket, original = socket.onmessage;
        window._heldReadiness = [];
        socket.onmessage = event => {
            if (JSON.parse(event.data)[0] === 'shell_state') window._heldReadiness.push(event);
            else original.call(socket, event);
        };
        window._releaseReadiness = () => {
            socket.onmessage = original;
            for (const event of window._heldReadiness) original.call(socket, event);
        };
    }""")
    page.evaluate("document.getElementById('webterm-iframe').contentWindow.postMessage({action:'__EXEC', request_id:'input-race', command:'show version'}, location.origin)")
    frame.wait_for_function("terminal.session.pendingExecutions.has('input-race') && window._heldReadiness.length > 0")
    frame.evaluate("terminal.term.input('retained-input'); window._releaseReadiness()")
    frame.wait_for_function("terminal.session.requests.has('input-race')")
    assert frame.evaluate("terminal.session.requests.get('input-race').accepted") is False
    frame.wait_for_function("document.querySelector('.xterm-rows').innerText.includes('retained-input')")
    assert 'retained-input' in _rows(frame)
    frame.evaluate("terminal.term.input('\\x15')")
    frame.wait_for_function('terminal.session.idle && !terminal.session.lineDirty')
    ### This test's shell only: the shells earlier tests left in the server's tmux sessions keep
    ### their own readiness files.
    snapshots = [
        path for path in webterm_server.root.rglob('shell-state/*.json')
        if path.stat().st_mtime >= started
    ]
    assert snapshots, 'The shell did not publish readiness.'
    frame.evaluate("terminal.term.input('exit\\r')")
    frame.wait_for_function("document.querySelector('.xterm-rows').innerText.includes('[CLOSED]')")
    remaining = [path.name for path in snapshots if path.exists()]
    assert not remaining, f'Exited shell retained stale readiness: {remaining}'
    assert _errors(tab) == [], _errors(tab)
    page.close()


def test_exec_refuses_what_the_dashboard_does_not_offer(server, tab):
    tab.login()
    from playwright.sync_api import expect
    expect(tab.page.locator('#go-button')).to_be_hidden()
    ### The server also requires authentication for direct action requests.
    anonymous = tab.page.request.post(
        f"{server.base_url}/execute", data=json.dumps({'sysargs': ['show', 'version']}),
        headers={'content-type': 'application/json'},
    )
    assert anonymous.status in (401, 403)
    assert _errors(tab) == [], _errors(tab)


def test_exec_sends_the_subaction_the_dashboard_shows(webterm_server, context):
    """`show pipes` -> `watch` shows `jobs` (`watch` has no `pipes`): Exec sends `watch jobs`."""
    tab = Tab(context.new_page(), webterm_server.base_url)
    tab.login()
    page = tab.page
    page.select_option('#action-dropdown', 'watch')
    page.wait_for_function(
        "![...document.querySelectorAll('#subaction-dropdown option')].some(o => o.value === 'pipes')"
    )
    assert page.eval_on_selector('#subaction-dropdown', 'e => e.value') == 'jobs'
    with page.expect_request(
        lambda r: '_dash-update-component' in r.url and 'exec-store' in (r.post_data or '')
    ) as request:
        page.click('#go-button')
    body = json.loads(request.value.post_data)
    state = {
        f"{item['id']}.{item['property']}": item.get('value')
        for item in body.get('state', [])
        if isinstance(item, dict) and isinstance(item.get('id'), str)
    }
    assert state['action-dropdown.value'] == 'watch'
    assert state['subaction-dropdown.value'] == 'jobs'
    ### A subaction the new action also has is kept.
    page.select_option('#subaction-dropdown', 'runs')
    page.select_option('#action-dropdown', 'show')
    page.wait_for_function(
        "[...document.querySelectorAll('#subaction-dropdown option')].some(o => o.value === 'pipes')"
    )
    assert page.eval_on_selector('#subaction-dropdown', 'e => e.value') == 'runs'
    assert _errors(tab) == [], _errors(tab)


def test_dashboard_buttons_keep_their_rows_at_every_width(webterm_server, context):
    """No label wraps or clips and the output's tabs stay on one row, at every width."""
    tab = Tab(context.new_page(), webterm_server.base_url)
    tab.login()
    page = tab.page
    page.wait_for_selector('#go-button')
    measure = """() => {
        const box = id => document.getElementById(id).getBoundingClientRect();
        const tabs = ['show-webterm-button', 'get-pipes-button', 'get-jobs-button',
                      'get-pipelines-button'];
        const buttons = ['go-button', ...tabs].map(id => document.getElementById(id));
        return {
            clipped: buttons.filter(b => b.scrollWidth > b.clientWidth + 1).map(b => b.id),
            heights: tabs.map(id => Math.round(box(id).height)),
            tops: tabs.map(id => Math.round(box(id).top)),
            run_height: box('go-button').height,
            page_width: document.documentElement.scrollWidth,
            view_width: document.documentElement.clientWidth,
        };
    }"""
    for width in (1600, 1280, 1100, 1000, 900, 700, 480, 360):
        page.set_viewport_size({'width': width, 'height': 900})
        page.wait_for_timeout(100)
        layout = page.evaluate(measure)
        assert layout['clipped'] == [], (width, layout)
        assert len(set(layout['heights'])) == 1, (width, layout)
        assert len(set(layout['tops'])) == 1 and layout['run_height'] < 50, (width, layout)
        assert layout['page_width'] <= layout['view_width'], (width, layout)
    ### Plugins, Users and Runs are pages of the navigation now, not a "More" menu here.
    assert page.locator('#get-items-menu').count() == 0
    assert page.locator('#get-runs-button').count() == 0
    assert _errors(tab) == [], _errors(tab)


def test_an_operator_sees_the_action_catalog_when_exec_is_unavailable(server, tab):
    """The action catalog respects the Operator role when the web terminal is disabled."""
    from playwright.sync_api import expect

    result = server.python("""
import meerschaum as mrsm
from tests.quick_users import User
conn = mrsm.get_connector('sql:w7console')
success, msg = conn.register_user(User('bobby', 'correct-horse-2', instance=conn, attributes={'role': 'operator'}))
assert success, msg
""")
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login('bobby', 'correct-horse-2')
    ### The dashboard's own omit list comes from the server (`GET /execute/policy`).
    options = tab.page.locator('#action-dropdown option').all_inner_texts()
    assert 'show' in options and 'sh' not in options and 'stack' not in options
    expect(tab.page.locator('#go-button')).to_be_hidden()
    assert _errors(tab) == [], _errors(tab)


def test_manage_menu_syncs_a_pipe_and_confirms_destructive_actions(webterm_server, context):
    from tests.console.test_webterm import _open_terminal, _wait_for_text
    server = webterm_server
    tab = Tab(context.new_page(), server.base_url)
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    frame = _open_terminal(tab.page, server.base_url, '/dash/terminal')
    frame.wait_for_function('window.terminal.session.idle === true')
    tab.page.click('#get-pipes-button')
    tab.page.wait_for_selector('.card-title:has-text("w7parent")')
    card = tab.page.locator('.card:has(.card-title:has-text("w7parent"))').first
    card.locator('.dropdown-toggle:has-text("Manage")').click()
    tab.page.click('.dropdown-menu.show .dropdown-item:text-is("Sync")')
    _wait_for_text(frame, 'w7parent')
    frame.wait_for_function('window.terminal.session.idle === true')
    assert tab.page.locator('#webterm-div').is_visible()
    assert not tab.page.locator('#exec-div').is_visible()

    assert not tab.page.locator('#content-div-right').is_visible()
    tab.page.click('#get-pipes-button')
    card.wait_for(state='visible')
    assert not tab.page.locator('#webterm-div').is_visible()
    ### Clear asks first: cancel leaves the data alone.
    before_rows = server.python(ROWCOUNT).stdout.strip()
    assert before_rows.isdigit() and int(before_rows) >= 2, before_rows
    card.locator('.dropdown-toggle:has-text("Manage")').click()
    tab.page.click('.dropdown-menu.show .dropdown-item:text-is("Clear")')
    tab.page.wait_for_selector('.modal.show')
    assert 'clear' in tab.page.inner_text('#manage-confirm-body')
    assert "Pipe(" in tab.page.inner_text('#manage-confirm-body')
    tab.page.click('#manage-cancel-button')
    tab.page.wait_for_selector('.modal.show', state='detached')
    rows = server.python(ROWCOUNT)
    assert rows.stdout.strip() == before_rows, rows.stdout + rows.stderr[-500:]
    assert _errors(tab) == [], _errors(tab)


def test_the_console_embeds_the_servers_terminal(webterm_server, context):
    base = webterm_server.base_url
    tab = Tab(context.new_page(), base)
    tab.login()
    cookie = [c for c in context.cookies() if c['name'] == 'mrsm-session-id'][0]['value']
    tab.goto('/dash/webterm', '#webterm-iframe')
    assert tab.page.get_attribute('#webterm-iframe', 'src') == f"/webterm/{cookie}"
    response = tab.page.request.get(f"{base}/webterm/{cookie}")
    assert response.status == 200, response.status
    assert 'Meerschaum' in response.text()
    ### The Terminal page embeds the same terminal beside the action form, and the navigation
    ### links to it for a user who may use it.
    tab.goto('/dash', '#overview-page')
    tab.page.click('#console-nav-terminal')
    tab.page.wait_for_selector('#go-button')
    tab.page.wait_for_selector('#webterm-iframe')
    assert tab.page.get_attribute('#webterm-iframe', 'src') == f"/webterm/{cookie}"
    ### The terminal shares the native API listener; no separate terminal service is started.
    assert webterm_server.port_is_open(webterm_server.port)
    if webterm_server.webterm_port != webterm_server.port:
        assert not webterm_server.port_is_open(webterm_server.webterm_port)
    assert _errors(tab) == [], _errors(tab)


def test_without_the_terminal_the_dashboard_shows_the_banner(server, tab):
    tab.login()
    ### `server` runs with `--no-webterm`: v4's banner takes the terminal's place.
    tab.page.wait_for_selector('#console-pre')
    assert 'v' in tab.page.inner_text('#console-pre')
    assert tab.page.locator('#webterm-iframe').count() == 0
    tab.goto('/dash/webterm', '#action-dropdown')
    assert tab.page.locator('#webterm-iframe').count() == 0
    assert _errors(tab) == [], _errors(tab)


def test_pipeline_cards_lazy_manage_terminal_and_runs_stay_in_console(webterm_server, context):
    from tests.console.test_webterm import _open_terminal, _wait_for_text
    server = webterm_server
    setup = server.python(SETUP_PIPES + "\nfrom meerschaum.core.Pipeline._saved import save_pipeline\nsave_pipeline('console-list', ['sql:w7console|sql:w7console|w7parent|None', 'sql:w7console|sql:w7console|w7child|None'], 'sql:w7console')\n")
    assert setup.returncode == 0, setup.stderr[-2000:]
    automatic = server.mrsm('show', 'version', '-d', '--name', 'execute-console-run', '--yes', '--nopretty')
    assert automatic.returncode == 0, automatic.stderr[-2000:]
    metadata = server.python("from meerschaum.jobs import Job; j=Job('execute-console-run', executor_keys='local'); d=j.daemon; p=dict(d.properties); p['mrsm_execution']={'kind':'temporary_execution'}; p['mrsm_owner']='alice'; d.properties=p; assert d.write_properties()[0]")
    assert metadata.returncode == 0, metadata.stderr[-2000:]
    tab = Tab(context.new_page(), server.base_url)
    tab.login()
    frame = _open_terminal(tab.page, server.base_url, '/dash/terminal')
    frame.wait_for_function('window.terminal.session.idle === true')
    tab.page.click('#get-pipelines-button')
    card = tab.page.locator('.card:has(.card-header code:text-is("Pipeline(\'console-list\')"))').first
    card.wait_for()
    assert card.locator('table').count() == 0
    card.locator('.accordion-button').click()
    _wait_text(tab.page, '[id*="pipeline-card-details"]', 'No runs match')
    card.locator('.dropdown-toggle:has-text("Manage")').click()
    card.locator('.dropdown-item:text-is("Sync")').click()
    _wait_for_text(frame, 'console-list')
    frame.wait_for_function('window.terminal.session.idle === true')
    assert tab.page.locator('#webterm-div').is_visible()
    assert not tab.page.locator('#exec-div').is_visible()
    assert not tab.page.locator('#content-div-right').is_visible()
    tab.page.click('#get-pipelines-button')
    card.wait_for(state='visible')
    assert not tab.page.locator('#webterm-div').is_visible()
    ### The console's runs (once under the dashboard's "More" menu) are the Jobs page's Runs tab.
    assert tab.page.locator('#get-runs-button').count() == 0
    tab.goto('/dash/runs', '#jobs-page-tabs')
    _wait_text(tab.page, 'body', 'execute-console-run')
    assert tab.page.locator('#console-nav-jobs.active').count() == 1
    assert _errors(tab) == [], _errors(tab)
    tab.page.close()
