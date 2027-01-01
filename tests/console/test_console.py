"""
Playwright tests of the web console against a real `mrsm start api` (design §14 "Console tests",
D21): the Plotly Dash console of v4 on the Python API host behind the Rust server. Opt-in
(`MRSM_TEST_CONSOLE=1`); see `tests/console/conftest.py`. All data is synthetic.
"""

import pytest

from tests.console._page_interactions import _errors, _wait_text
from tests.console.conftest import USERNAME, Tab

pytestmark = pytest.mark.console

CORE_PAGES = (
    '/dash', '/dash/terminal', '/dash/connectors', '/dash/pipes', '/dash/jobs', '/dash/plugins',
    '/dash/users', '/dash/tokens', '/dash/pipelines', '/dash/password-reset',
)


def test_login_round_trip(server, context):
    page = context.new_page()
    tab = Tab(page, server.base_url)
    ### The console's pages need a login: `/dash` is the login page without a session.
    tab.goto('/dash', '#username-input')
    assert page.locator('#login-button').is_visible()

    ### A wrong password does not start a session.
    page.fill('#username-input', USERNAME)
    page.fill('#password-input', 'not-the-password')
    page.click('#login-button')
    _wait_text(page, '#login-alert-div', 'Invalid login')
    assert not [c for c in context.cookies() if c['name'] == 'mrsm-session-id']

    tab.login()
    cookies = [c for c in context.cookies() if c['name'] == 'mrsm-session-id']
    assert len(cookies) == 1
    assert cookies[0]['httpOnly'] is True and cookies[0]['sameSite'] == 'Lax'
    assert cookies[0]['path'] == '/'
    assert _errors(tab) == []

    tab.sign_out()
    page.wait_for_selector('#username-input')
    assert not [c for c in context.cookies() if c['name'] == 'mrsm-session-id']
    tab.goto('/dash/pipes', '#username-input')


@pytest.mark.smoke
def test_every_console_page_renders_without_errors(server, tab):
    tab.login()
    for path in CORE_PAGES:
        tab.goto(path, '#pages-navbar-div')
        tab.page.wait_for_load_state('networkidle')
        assert tab.page.locator('#logo-img').count() == 1, path
        ### Every console page has the top navigation (not a plugin page's plain bar).
        assert tab.page.get_attribute('#pages-navbar-div', 'data-mrsm-nav') == 'console', path
        assert tab.page.url.startswith(f"{server.base_url}/dash"), path
    assert _errors(tab) == [], _errors(tab)

    ### The navigation: the console's pages, the plugins' pages (grouped) and the user menu.
    tab.goto('/dash/pipes', '#pages-navbar-div')
    nav = tab.page.inner_text('#pages-navbar-div')
    for label in ('Pipes', 'Pipelines', 'Jobs', 'Connectors', 'Plugins', 'Pages', USERNAME):
        assert label in nav, label
    ### `server` runs `--no-webterm`: no Terminal link.
    assert tab.page.locator('#console-nav-terminal').count() == 0
    tab.page.click('#console-nav-pages .dropdown-toggle')
    menu = tab.page.inner_text('#console-nav-pages')
    assert 'W7 Python' in menu and 'W7 Figure' in menu
    assert 'W7 Dash' in menu
    tab.page.click('#console-nav-pages .dropdown-item:has-text("W7 Dash")')
    tab.page.wait_for_selector('#w7-dash-title')
    ### A plugin's page keeps its own layout under the plain bar.
    assert tab.page.get_attribute('#pages-navbar-div', 'data-mrsm-nav') == 'plugin'
    assert _errors(tab) == [], _errors(tab)

    ### No logo menu any more: the logo is the Overview.
    tab.goto('/dash/jobs', '#pages-navbar-div')
    assert tab.page.locator('#pages-offcanvas').count() == 0
    tab.page.click('#logo-img')
    tab.page.wait_for_selector('#overview-page')
    assert tab.page.url.rstrip('/') == f"{server.base_url}/dash"
    assert _errors(tab) == [], _errors(tab)


def test_users_page_lists_the_users(server, tab):
    tab.login()
    tab.goto('/dash/users', '#users-table')
    tab.page.wait_for_selector(f'#users-table tbody tr:has(a:text-is("{USERNAME}"))')
    row = tab.page.locator(f'#users-table tbody tr:has(a:text-is("{USERNAME}"))')
    assert 'Admin' in row.inner_text()
    assert _errors(tab) == [], _errors(tab)


def test_tokens_page_registers_a_token(server, tab):
    tab.login()
    tab.goto('/dash/tokens')
    tab.page.wait_for_selector('#tokens-create-button')
    assert tab.page.inner_text('#tokens-create-button') == 'New token'
    tab.page.click('#tokens-create-button')
    tab.page.wait_for_selector('.modal.show')
    tab.page.fill('.modal.show input[type=text]', 'w7-token')
    tab.page.click('.modal.show button:text-is("Create token")')
    _wait_text(tab.page, '.modal.show', 'Client Secret')
    shown = tab.page.inner_text('.modal.show')
    assert 'Client Secret' in shown and 'mrsm-key:' in shown
    ### The secret is only ever shown once: it is stored hashed.
    listing = tab.page.request.get(f"{server.base_url}/tokens")
    assert listing.status in (200, 401, 403)
    assert _errors(tab) == [], _errors(tab)


def test_no_dash_serves_no_console_and_no_plugin_pages(nodash_server, context):
    base = nodash_server.base_url
    page = context.new_page()
    for path in ('/dash/pipes', '/dash/w7-figure', '/dash/w7-dash', '/dash/_dash-layout',
                 '/_pages/w7-figure'):
        response = page.request.get(f"{base}{path}", max_redirects=0)
        assert response.status in (404, 401, 403) or 'pip install' in response.text(), path
    assert 'dash-renderer' not in page.request.get(f"{base}/dash/").text()
    ### The API plugin's routes still work through the host.
    assert page.request.get(f"{base}/w7/session").json() == {'active': False, 'username': None}
    assert page.request.get(f"{base}/version").status == 200


def test_no_auth_console_needs_no_login(noauth_server, context):
    tab = Tab(context.new_page(), noauth_server.base_url)
    ### The Overview opens without a login, and so does the Terminal page.
    tab.goto('/dash', '#overview-page')
    tab.goto('/dash/terminal', '#main-div')
    tab.wait_for_dashboard()
    ### No-auth keeps the console open and disables the web terminal.
    assert not tab.page.locator('#go-button').is_visible()
    assert tab.page.locator('#webterm-iframe').count() == 0
    for path in ('/dash/pipes', '/dash/jobs', '/dash/tokens', '/dash/pipelines'):
        tab.goto(path)
        assert tab.page.locator('#username-input').count() == 0, path
    assert tab.errors == [], tab.errors


def test_without_dash_the_console_is_a_pointer_page(nodashpkg_server, context):
    """
    When the host cannot import Dash it says so, and `/dash` explains how to get the console
    (the standalone binary serves the API, `/docs`, `/engine/*` and MCP; the console is Python's).
    """
    base = nodashpkg_server.base_url
    page = context.new_page()
    response = page.request.get(f"{base}/dash")
    assert response.status == 200
    assert 'pip install meerschaum[dash]' in response.text()
    assert 'dash-renderer' not in response.text()
    assert page.request.get(f"{base}/dash/").status == 200
    assert page.request.get(f"{base}/dash/pipes").status == 404
    ### The rest of the server, and the host's plugin routes, are unaffected.
    assert page.request.get(f"{base}/version").status == 200
    assert page.request.get(f"{base}/w7/session").json() == {'active': False, 'username': None}
    ### One warning in the log, not one per request.
    log = nodashpkg_server.log_path.read_text(errors='replace')
    assert log.count('The web console is not available') <= 1
    assert 'Traceback' not in log, log[-2000:]
