#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The login card, Settings, the Terminal's action builder and the navigation bar in a browser.
Opt-in (`MRSM_TEST_CONSOLE=1`); see `tests/console/conftest.py`.
"""

import pytest

from tests.console.conftest import Tab, USERNAME, PASSWORD

pytestmark = pytest.mark.console

FITS = "document.documentElement.scrollWidth <= document.documentElement.clientWidth"


@pytest.mark.parametrize('width', [1280, 390])
def test_login_says_a_wrong_password_in_its_card(server, tab, width):
    page = tab.page
    page.set_viewport_size({'width': width, 'height': 800})
    tab.goto('/dash/login', '#username-input')
    card = page.locator('.account-card')
    field = page.locator('#username-input')
    ### One centered card: the fields are under each other and inside it.
    page.wait_for_timeout(300)
    before, outer = field.bounding_box(), card.bounding_box()
    password = page.locator('#password-input').bounding_box()
    assert password['y'] > before['y'] + before['height'] and password['x'] == before['x']
    assert abs((outer['x'] + outer['width'] / 2) - width / 2) <= 1, outer
    page.fill('#username-input', USERNAME)
    page.fill('#password-input', 'not-the-password')
    page.press('#password-input', 'Enter')
    card.locator('.alert').wait_for()
    assert 'Invalid login' in card.locator('.alert').inner_text()
    assert field.bounding_box() == before, "the message moved the form"
    assert page.evaluate(FITS)
    page.fill('#password-input', PASSWORD)
    page.press('#password-input', 'Enter')
    page.wait_for_selector('#overview-page', timeout=30000)


def test_settings_changes_the_theme(server, tab):
    tab.login()
    tab.goto('/dash/settings', '#password-reset-input')
    page = tab.page
    assert page.inner_text('h1') == 'Settings'
    for label, theme in (('Dark', 'dark'), ('Light', 'light')):
        page.locator('main, #page-layout-div').first.get_by_role('button', name=label, exact=True).click()
        page.wait_for_function("t => document.documentElement.dataset.mrsmTheme === t", arg=theme)
    assert list(tab.errors) == [], tab.errors


@pytest.mark.parametrize('width', [1280, 390])
def test_the_action_builder_previews_and_runs_its_command(webterm_server, context, width):
    tab = Tab(context.new_page(), webterm_server.base_url)
    page = tab.page
    page.set_viewport_size({'width': width, 'height': 900})
    tab.login(path='/dash/terminal')
    preview = "text => document.getElementById('command-preview').textContent.includes(text)"
    page.wait_for_function(preview, arg='mrsm show pipes')
    ### A flag and its value, typed at once; a second row does not undo the first.
    page.click('#add-flag-button')
    row = page.locator('.terminal-flag-row')
    row.first.locator('.dash-dropdown').click()
    page.get_by_role('option', name='--workers').first.click()
    page.keyboard.press('Escape')
    row.first.get_by_placeholder('Value').fill('4')
    page.click('#add-flag-button')
    row.nth(1).wait_for()
    page.wait_for_function(preview, arg='--workers 4')
    assert row.first.get_by_placeholder('Value').input_value() == '4'
    row.first.get_by_role('button', name='Remove flag').click()
    page.wait_for_function("document.querySelectorAll('.terminal-flag-row').length === 1")
    page.wait_for_function(
        "!document.getElementById('command-preview').textContent.includes('--workers')"
    )
    ### The output's tabs: Run goes back to the terminal.
    active = page.locator('.terminal-tabs .active')
    page.click('#get-pipelines-button')
    page.wait_for_function("document.getElementById('get-pipelines-button').classList.contains('active')")
    page.click('#go-button')
    page.wait_for_function("document.getElementById('show-webterm-button').classList.contains('active')")
    assert active.count() == 1
    page.wait_for_selector('#webterm-div', state='visible')
    assert page.evaluate(FITS)
    assert list(tab.errors) == [], tab.errors


def test_the_navigation_bar_fits_with_long_names(server, context):
    """One row from the toggler's width up, with a long instance, a long username and a search button."""
    tab = Tab(context.new_page(), server.base_url)
    tab.login(path='/dash/tokens')
    page = tab.page
    page.evaluate("""() => {
        const right = document.querySelector('.console-nav-right');
        const select = document.getElementById('pages-instance-select');
        select.add(new Option('sql:an_instance_with_a_very_long_name', 'x', true, true));
        if (!document.getElementById('pages-team-select')) {
            const team = select.parentElement.cloneNode(true);
            team.className = 'console-nav-team';
            team.querySelector('select').className = 'custom-select custom-select-sm form-select team-select';
            right.prepend(team);
        }
        document.querySelector('.console-nav-username').textContent = 'a-rather-long-username';
        const search = document.createElement('button');
        search.className = 'btn btn-secondary btn-sm text-nowrap';
        search.textContent = 'Search Ctrl K';
        right.prepend(search);
    }""")
    for width in (1200, 1240, 1280, 1320, 1366, 1400, 1440, 1520, 1600):
        page.set_viewport_size({'width': width, 'height': 800})
        page.wait_for_timeout(100)
        layout = page.evaluate("""() => {
            const box = e => e.getBoundingClientRect();
            const right = [...document.querySelector('.console-nav-right').children].map(box);
            const links = [...document.querySelector('.console-nav-links').children].map(box);
            return {
                height: box(document.querySelector('.console-nav')).height,
                gaps: [...links, ...right].map((b, i, all) => i ? b.left - all[i - 1].right : 0),
                end: right[right.length - 1].right,
            };
        }""")
        assert page.evaluate(FITS), (width, layout)
        assert layout['end'] <= width and layout['height'] < 70, (width, layout)
        assert min(layout['gaps']) >= -0.5, (width, layout)
