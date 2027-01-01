#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The quick search in a browser: how it opens, the keyboard, what it offers a viewer, and its phone
sheet. `tests/api_host/test_quick_search.py` checks the server's answers. Opt-in
(`MRSM_TEST_CONSOLE=1`); all data is synthetic.
"""

import pytest

from tests.console.conftest import Tab
from tests.console._page_interactions import SETUP_PIPES, _errors

pytestmark = pytest.mark.console

VIEWER = SETUP_PIPES + """
from tests.quick_users import User
viewer = User('w7searcher', 'correct-horse-6', attributes={'role': 'viewer'}, instance=conn)
if conn.get_user_id(viewer) is None:
    assert conn.register_user(viewer)[0]
"""

OPTIONS = "[...document.querySelectorAll('#quick-search [role=option]')].map(option => option.firstElementChild.textContent)"
ACTIVE = (
    "document.getElementById(document.getElementById('quick-search-input')"
    ".getAttribute('aria-activedescendant'))?.firstElementChild.textContent"
)


def _open(page, how='Control+k'):
    if how.startswith('#'):
        page.click(how)
    else:
        page.keyboard.press(how)
    page.wait_for_selector('#quick-search[open] [role=option]', timeout=30000)


def _search(page, text, first):
    page.fill('#quick-search-input', text)
    page.wait_for_function(f"first => ({OPTIONS})[0] === first", arg=first, timeout=30000)


def test_it_finds_and_opens_with_the_keyboard(server, tab):
    result = server.python(VIEWER)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login(path='/dash')
    page = tab.page
    page.wait_for_selector('#console-nav-search')
    asked = []
    page.on('request', lambda request: asked.append(request.url) if '_quick-search' in request.url else None)
    page.wait_for_timeout(500)
    ### It costs nothing until it is opened: no request, no element.
    assert asked == [] and page.locator('#quick-search').count() == 0

    _open(page)
    assert {'New pipe', 'New job', 'New Pipeline', 'Switch theme', 'Pipes'} <= set(page.evaluate(OPTIONS))
    field = page.locator('#quick-search-input')
    assert field.get_attribute('role') == 'combobox' and field.get_attribute('aria-expanded') == 'true'
    assert page.evaluate("document.activeElement.id") == 'quick-search-input'
    _search(page, 'w7PARENT', "Pipe('sql:w7console', 'w7parent')")
    assert page.locator('#quick-search mark').first.inner_text() == 'w7parent'
    ### One request for the opening; a small instance is searched in the browser.
    assert len(asked) == 1
    page.fill('#quick-search-input', 'w7')
    page.wait_for_function(f"({OPTIONS}).length > 2", timeout=30000)
    page.keyboard.press('ArrowDown')
    second = page.evaluate(OPTIONS)[1]
    assert page.evaluate(ACTIVE) == second
    page.keyboard.press('ArrowUp')
    page.keyboard.press('ArrowUp')
    assert page.evaluate(ACTIVE) == page.evaluate(OPTIONS)[-1]
    page.fill('#quick-search-input', 'nothing is called this')
    page.wait_for_function("document.getElementById('quick-search-status').textContent === 'No matches'")

    _search(page, 'w7parent', "Pipe('sql:w7console', 'w7parent')")
    page.keyboard.press('Enter')
    page.wait_for_selector('#pipe-detail-title', timeout=30000)
    assert page.url.split('?')[0].endswith('/dash/pipes/sql%3Aw7console/w7parent')
    assert not page.is_visible('#quick-search')

    ### The last choice comes first; Escape closes.
    page.locator('#pipe-detail-title').click()
    _open(page, '/')
    assert page.evaluate(OPTIONS)[0] == "Pipe('sql:w7console', 'w7parent')"
    page.keyboard.press('Escape')
    page.locator('#quick-search').wait_for(state='hidden')

    ### `/` is a character in a field.
    tab.goto('/dash/pipes', 'tr.pipes-table-row')
    page.click('#pipes-search')
    page.keyboard.press('/')
    assert page.input_value('#pipes-search') == '/' and not page.is_visible('#quick-search')

    ### Commands.
    _open(page, '#console-nav-search')
    before = page.evaluate("document.documentElement.dataset.mrsmTheme")
    _search(page, 'switch theme', 'Switch theme')
    page.keyboard.press('Enter')
    page.wait_for_function("before => document.documentElement.dataset.mrsmTheme !== before", arg=before)
    _open(page)
    _search(page, 'new job', 'New job')
    page.keyboard.press('Enter')
    page.wait_for_selector('.modal.show #new-job-arguments', timeout=30000)
    assert _errors(tab) == [], _errors(tab)


def test_a_viewer_is_offered_only_what_they_may_do(server, context):
    result = server.python(VIEWER)
    assert result.returncode == 0, result.stderr[-2000:]
    tab = Tab(context.new_page(), server.base_url)
    ### Without a session there is no search.
    tab.goto('/dash', '#username-input')
    tab.page.keyboard.press('Control+k')
    assert tab.page.locator('#console-nav-search').count() == 0 and tab.page.locator('#quick-search').count() == 0
    tab.login('w7searcher', 'correct-horse-6', path='/dash')
    _open(tab.page)
    offered = tab.page.evaluate(OPTIONS)
    assert 'Switch theme' in offered and 'Pipes' in offered
    assert not {'New pipe', 'New job', 'New Pipeline', 'Terminal'} & set(offered)


def test_it_is_a_full_screen_sheet_on_a_phone(server, browser):
    context = browser.new_context(viewport={'width': 390, 'height': 844}, has_touch=True)
    try:
        tab = Tab(context.new_page(), server.base_url)
        tab.login(path='/dash')
        page = tab.page
        page.click('#navbar-toggler')
        page.locator('#console-nav-search').wait_for(state='visible')
        page.wait_for_timeout(500)
        assert page.locator('#console-nav-search').bounding_box()['height'] >= 44
        _open(page, '#console-nav-search')
        box = page.locator('#quick-search').bounding_box()
        assert [round(box[key]) for key in ('x', 'y', 'width', 'height')] == [0, 0, 390, 844]
        heights = page.evaluate(
            "[...document.querySelectorAll('#quick-search [role=option], #quick-search-close')]"
            ".map(element => element.getBoundingClientRect().height)"
        )
        assert min(heights) >= 44, heights
        assert page.evaluate('document.documentElement.scrollWidth') <= 390
        page.click('#quick-search-close')
        page.locator('#quick-search').wait_for(state='hidden')
        assert _errors(tab) == [], _errors(tab)
    finally:
        context.close()


def test_the_tab_is_named_after_its_page_and_the_keyboard_skips_the_navigation(server, tab):
    tab.login()
    tab.goto('/dash/pipes', '#pipes-page')
    page = tab.page
    page.wait_for_function("document.title === 'Pipes · Meerschaum'", timeout=30000)
    assert page.locator('[aria-current=page]').all_inner_texts() == ['Pipes']
    page.evaluate('document.body.focus()')
    page.keyboard.press('Tab')
    assert page.evaluate('document.activeElement.id') == 'console-skip-link'
    page.keyboard.press('Enter')
    assert page.evaluate('document.activeElement.id') == 'pipes-page'
    page.evaluate("mrsmNavigate('/dash/nope')")
    page.wait_for_function("document.title === 'Page not found · Meerschaum'", timeout=30000)
    assert page.locator('h1').count() == 1
