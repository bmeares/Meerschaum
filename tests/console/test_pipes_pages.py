#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Pipes pages against a real `mrsm start api`: the table renders,
searches, filters, sorts and opens a pipe; a pipe's tabs render; Sync streams its output and
the destructive actions confirm with the pipe's metric key; Manage is offered to sessions that
may run actions only; New pipe previews a query (its columns fill the pickers) and registers the
pipe; every page fits a phone. Opt-in (`MRSM_TEST_CONSOLE=1`); all data is synthetic.
"""

import json

import pytest

from tests.console.conftest import Server, Tab, USERNAME, PASSWORD, CONNECTOR_SECRET
from tests.console._page_interactions import SETUP_PIPES, _set_editor, _wait_text, _errors

pytestmark = pytest.mark.console

PARENT = '/dash/pipes/sql:w7console/w7parent'

MORE_PIPES = SETUP_PIPES + """
for i in range(12):
    pipe = mrsm.Pipe('sql:w7console', f'w7table_{i:02d}', instance='sql:w7console', parameters={
        'columns': {'datetime': 'dt', 'id': 'id'},
        ### No `{{ Pipe() }}` reference: the other tests count `w7parent`'s children.
        'sql': "SELECT * FROM w7_raw",
        'tags': ['w7tables'] + (['w7odd'] if i % 2 else []),
    })
    if pipe.get_id() is None:
        assert pipe.register()[0]
"""

ROWS = (
    "import meerschaum as mrsm, json\n"
    "pipe = mrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console')\n"
    "print('JSON:' + json.dumps({{'id': pipe.get_id(), 'rows': pipe.get_rowcount(),\n"
    "    'parameters': pipe.get_parameters(apply_symlinks=False, refresh=True)}}))\n"
)


def _pipe(server, metric):
    out = server.python(ROWS.format(metric=metric))
    assert out.returncode == 0, out.stderr[-2000:]
    return json.loads([line for line in out.stdout.splitlines() if line.startswith('JSON:')][-1][5:])


def _stats_loaded(page):
    page.wait_for_function(
        "() => document.querySelectorAll('tr.pipes-table-row').length > 0 && "
        "![...document.querySelectorAll('.pipes-col-rows')].some(td => td.textContent.trim() === '…')",
        timeout=60000,
    )


def _labels(page):
    return [label.strip() for label in page.locator('tr.pipes-table-row .pipes-col-pipe a').all_inner_texts()]


def _rows_column(page):
    """The counted Rows cells of the table, in order (exact on SQLite; `—` cells sort last)."""
    texts = [text.strip().replace(',', '') for text in page.locator('tr.pipes-table-row .pipes-col-rows').all_inner_texts()]
    return [int(text) for text in texts if text.isdigit()]


@pytest.fixture(scope='module')
def secure_server():
    """A server whose non-administrators may not run actions (`start api --secure`)."""
    instance = Server('secure', args=['--secure'], native=False)
    try:
        instance.start()
        result = instance.python(SETUP_PIPES + """
from tests.quick_users import User
assert conn.register_user(User('w7user', 'correct-horse-3', instance=conn))[0]
""")
        assert result.returncode == 0, result.stderr[-2000:]
    except Exception:
        instance.stop()
        raise
    yield instance
    instance.stop()


@pytest.mark.smoke
def test_table_lists_searches_filters_sorts_and_opens_a_pipe(server, tab):
    result = server.python(MORE_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.goto('/dash/pipes', 'tr.pipes-table-row')
    _stats_loaded(tab.page)
    labels = _labels(tab.page)
    assert "Pipe('sql:w7console', 'w7parent')" in labels and "Pipe('sql:w7console', 'w7child')" in labels
    ### Internal pipes (a saved Pipeline's registry) are not listed.
    assert not any("Pipe('mrsm'" in label for label in labels)
    parent_row = tab.page.locator('tr.pipes-table-row', has_text="'w7parent'")
    rows = _pipe(server, 'w7parent')['rows']
    assert rows >= 2
    assert parent_row.locator('.pipes-col-rows').inner_text().strip() == f"{rows:,}"
    ### The sync time is relative, with the full time in its title.
    sync_time = parent_row.locator('.pipes-col-sync-time')
    assert sync_time.get_attribute('title').startswith('2026-') and sync_time.inner_text().strip()
    assert 'pipes' in tab.page.inner_text('#pipes-summary')

    ### Search matches keys, targets and tags.
    tab.page.fill('#pipes-search', 'w7odd')
    tab.page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length === 6", timeout=30000)
    tab.page.fill('#pipes-search', '')
    tab.page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length > 6", timeout=30000)

    ### A tag filter is in the URL; a shared link opens filtered.
    tab.goto('/dash/pipes?tags=w7tables', 'tr.pipes-table-row')
    tab.page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length === 12", timeout=30000)
    assert 'w7tables' in tab.page.inner_text('#pipes-tags-dropdown')

    ### Sorting by Rows: most rows first, again the other way (other tests may sync more pipes,
    ### so the order is checked, not which pipe comes first).
    tab.goto('/dash/pipes?connector_keys=sql%3Aw7console', 'tr.pipes-table-row')
    _stats_loaded(tab.page)
    tab.page.click('#pipes-sort-rows')
    tab.page.wait_for_function(
        "document.getElementById('pipes-header-rows').getAttribute('aria-sort') === 'descending'",
        timeout=30000,
    )
    _stats_loaded(tab.page)
    assert _rows_column(tab.page)[0] >= rows
    assert _rows_column(tab.page) == sorted(_rows_column(tab.page), reverse=True)
    tab.page.click('#pipes-sort-rows')
    tab.page.wait_for_function(
        "document.getElementById('pipes-header-rows').getAttribute('aria-sort') === 'ascending'",
        timeout=30000,
    )
    _stats_loaded(tab.page)
    assert _rows_column(tab.page) == sorted(_rows_column(tab.page))
    assert _rows_column(tab.page)[0] < rows

    ### A row opens its pipe's page in place.
    tab.page.locator('tr.pipes-table-row', has_text="'w7parent'").locator('.pipes-col-rows').click()
    tab.page.wait_for_selector('#pipe-detail-title', timeout=30000)
    assert tab.page.url.split('?')[0].endswith('/dash/pipes/sql%3Aw7console/w7parent')
    assert "Pipe('sql:w7console', 'w7parent')" in tab.page.inner_text('#pipe-detail-title')
    assert _errors(tab) == [], _errors(tab)


def test_selected_pipes_are_tagged_and_synced_together(server, tab):
    """
    Checkboxes, Shift for a range and Select all; the selection survives sorting and is dropped
    when the filters change; Add tag and Sync act on all of it at once, Sync as one job.
    """
    ### Two pipes of its own to sync: the other tests list `w7table_*` as never synced.
    result = server.python(MORE_PIPES + """
for name in ('w7sync_a', 'w7sync_b'):
    pipe = mrsm.Pipe('sql:w7console', name, instance='sql:w7console', parameters={
        'columns': {'datetime': 'dt', 'id': 'id'}, 'sql': "SELECT * FROM w7_raw",
    })
    if pipe.get_id() is None:
        assert pipe.register()[0]
""")
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.goto('/dash/pipes?tags=w7tables', 'tr.pipes-table-row')
    page = tab.page
    _stats_loaded(page)
    boxes = page.locator('#pipes-table .pipes-select')
    count = lambda text: page.wait_for_function(
        "text => document.getElementById('pipes-selected-count').textContent === text", arg=text, timeout=30000,
    )
    assert not page.is_visible('#pipes-bulk-bar')
    boxes.nth(2).click()
    boxes.nth(5).click(modifiers=['Shift'])
    count('4 pipes selected')
    ### A checkbox never opens its pipe.
    assert page.url.split('?')[0].endswith('/dash/pipes')
    ### Skip to content only moves the focus.
    page.focus('#console-skip-link')
    page.keyboard.press('Enter')
    page.wait_for_timeout(300)
    count('4 pipes selected')
    page.click('#pipes-sort-pipe')
    page.wait_for_function("document.getElementById('pipes-header-pipe').getAttribute('aria-sort') === 'descending'")
    page.wait_for_function("document.querySelectorAll('#pipes-table .pipes-select:checked').length === 4")
    page.click('#pipes-select-matching')
    count('12 pipes selected')

    ### Other filters, another selection.
    page.fill('#pipes-search', 'w7table_0')
    page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length === 10", timeout=30000)
    page.locator('#pipes-bulk-bar').wait_for(state='hidden')
    page.fill('#pipes-search', 'w7table_00')
    page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length === 1", timeout=30000)
    page.locator('#pipes-table .pipes-select-page').click()
    count('1 pipe selected')
    page.click('#pipes-bulk-tag')
    page.locator('#pipes-tag-input').wait_for(state='visible')
    page.fill('#pipes-tag-input', 'w7bulk')
    page.click('#pipes-tag-confirm')
    page.wait_for_selector('#pipes-bulk-alert .alert-success', timeout=30000)
    assert 'w7bulk' in _pipe(server, 'w7table_00')['parameters']['tags']
    assert 'w7bulk' not in _pipe(server, 'w7table_01')['parameters']['tags']

    ### An active filter is taken back with one click.
    page.fill('#pipes-search', 'w7sync_')
    page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length === 0", timeout=30000)
    page.locator('.pipes-active-filter', has_text='w7tables').click()
    page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length === 2", timeout=30000)
    assert 'tags=' not in page.url
    boxes.nth(0).click()
    boxes.nth(1).click()
    count('2 pipes selected')
    page.click('#pipes-bulk-sync')
    page.wait_for_selector('#pipes-bulk-alert a[href^="/dash/jobs/"]', timeout=60000)
    page.wait_for_function(
        "!document.querySelector('#pipes-bulk-alert .mrsm-status-run')", timeout=120000,
    )
    assert 'Synced 2 pipes' in page.inner_text('#pipes-bulk-alert')
    ### One job for both.
    assert page.locator('#pipes-bulk-alert a[href^="/dash/jobs/"]').count() == 1
    assert _pipe(server, 'w7sync_a')['rows'] and _pipe(server, 'w7sync_b')['rows']
    assert _errors(tab) == [], _errors(tab)


def test_a_pipes_tabs_render(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.goto(PARENT, '#pipe-overview')
    overview = tab.page.inner_text('#pipe-detail-content').lower()
    for text in ('Newest row', 'Last sync', 'Columns', 'datetime', 'Target'):
        assert text.lower() in overview, text
    for title, expect in (
        ('Data', '1–2 of 2'),
        ('Parameters', 'columns'),
        ('Definition', 'SELECT'),
        ('Lineage', 'w7child'),
        ('Overview', 'Last sync'),
    ):
        tab.page.click(f'#pipe-detail-tabs .nav-link:text-is("{title}")')
        _wait_text(tab.page, '#pipe-detail-content', expect)
    ### The active tab is in the URL.
    tab.page.click('#pipe-detail-tabs .nav-link:text-is("Definition")')
    tab.page.wait_for_function("location.search.includes('tab=definition')", timeout=30000)
    tab.goto(PARENT + '?tab=lineage', '#pipe-detail-tabs')
    _wait_text(tab.page, '#pipe-lineage', 'w7child')
    ### The old URL of a pipe's card still opens its page.
    tab.goto('/dash/pipes/sql:w7console/w7parent?instance=sql:w7console', '#pipe-overview')
    assert _errors(tab) == [], _errors(tab)


@pytest.mark.smoke
def test_sync_streams_its_output_and_destructive_actions_confirm(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.goto(PARENT, '#pipe-overview')
    for button in ('#pipe-action-sync', '#pipe-action-verify', '#pipe-edit-toggle', '#pipe-manage-menu'):
        assert tab.page.locator(button).count() == 1, button

    tab.page.click('#pipe-action-sync')
    tab.page.wait_for_selector('#pipe-action-panel:not([hidden])', timeout=30000)
    assert tab.page.inner_text('#pipe-action-command').startswith('sync pipes -c sql:w7console -m w7parent')
    tab.page.wait_for_function(
        "document.getElementById('pipe-action-status').textContent === 'finished'", timeout=120000,
    )
    assert tab.page.inner_text('#pipe-action-output').strip()

    ### Clear asks for the metric key; Cancel leaves the rows alone.
    before = _pipe(server, 'w7parent')['rows']
    assert before >= 2
    tab.page.click('#pipe-manage-menu .dropdown-toggle')
    tab.page.click('#pipe-manage-clear')
    tab.page.wait_for_selector('#pipe-confirm-modal', state='visible')
    assert "Pipe('sql:w7console', 'w7parent')" in tab.page.inner_text('#pipe-confirm-modal')
    assert tab.page.is_disabled('#pipe-confirm-button')
    tab.page.fill('#pipe-confirm-input', 'w7paren')
    assert tab.page.is_disabled('#pipe-confirm-button')
    tab.page.fill('#pipe-confirm-input', 'w7parent')
    tab.page.wait_for_function("!document.getElementById('pipe-confirm-button').disabled")
    tab.page.click('#pipe-confirm-cancel')
    tab.page.wait_for_selector('#pipe-confirm-modal', state='hidden')
    assert _pipe(server, 'w7parent')['rows'] == before

    ### Delete is confirmed the same way.
    tab.page.click('#pipe-manage-menu .dropdown-toggle')
    tab.page.click('#pipe-manage-delete')
    tab.page.wait_for_selector('#pipe-confirm-modal', state='visible')
    tab.page.wait_for_function("document.getElementById('pipe-confirm-button').textContent === 'Delete'")
    tab.page.click('#pipe-confirm-cancel')
    tab.page.wait_for_selector('#pipe-confirm-modal', state='hidden')
    assert _pipe(server, 'w7parent')['id'] is not None
    assert _errors(tab) == [], _errors(tab)


def test_actions_are_absent_for_a_user_who_may_not_run_them(secure_server, context):
    tab = Tab(context.new_page(), secure_server.base_url)
    ### Without a session the page is the login form.
    tab.goto(PARENT, '#username-input')
    assert tab.page.locator('#pipe-action-sync').count() == 0
    tab.login('w7user', 'correct-horse-3', path=PARENT)
    tab.goto(PARENT, '#pipe-overview')
    for button in ('#pipe-action-sync', '#pipe-action-verify', '#pipe-edit-toggle', '#pipe-manage-menu',
                   '#pipe-manage-delete'):
        assert tab.page.locator(button).count() == 0, button
    tab.goto('/dash/pipes', 'tr.pipes-table-row')
    assert tab.page.locator('#pipes-new-button').count() == 0
    ### An administrator gets them.
    admin = Tab(context.browser.new_context().new_page(), secure_server.base_url)
    admin.login(USERNAME, PASSWORD)
    admin.goto(PARENT, '#pipe-detail-tabs')
    admin.page.wait_for_selector('#pipe-manage-menu')
    assert admin.page.locator('#pipe-action-sync').count() == 1
    admin.goto('/dash/pipes', 'tr.pipes-table-row')
    assert admin.page.locator('#pipes-new-button').count() == 1
    assert _errors(tab) == [] and _errors(admin) == [], (_errors(tab), _errors(admin))
    admin.page.context.close()


@pytest.mark.smoke
def test_new_pipe_preview_fills_the_pickers_and_register_creates_the_pipe(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    metric = 'w7new'
    server.python(f"import meerschaum as mrsm\nmrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console').delete()\n")
    try:
        tab.login()
        tab.goto('/dash/pipes', 'tr.pipes-table-row')
        tab.page.click('#pipes-new-button')
        tab.page.wait_for_selector('#new-pipe-connector', timeout=30000)
        tab.page.fill('#new-pipe-connector', 'sql:w7console')
        tab.page.fill('#new-pipe-metric', metric)
        tab.page.evaluate(
            """(text) => {
                const el = document.getElementById('new-pipe-query');
                const editor = (el.classList.contains('ace_editor') ? el : el.querySelector('.ace_editor')).env.editor;
                editor.setValue(text, -1);
            }""",
            "SELECT * FROM {{ Pipe('sql:w7console', 'w7parent') }} ORDER BY dt",
        )
        tab.page.click('#new-pipe-preview')
        tab.page.wait_for_selector('#new-pipe-preview-result table', timeout=60000)
        preview = tab.page.inner_text('#new-pipe-preview-result')
        assert 'dt' in preview and 'val' in preview and '2026-01-01' in preview
        ### The datetime column is guessed; the columns are offered for both pickers.
        assert tab.page.input_value('#new-pipe-datetime') == 'dt'
        options = tab.page.eval_on_selector_all('#new-pipe-columns option', 'nodes => nodes.map(n => n.value)')
        assert options == ['dt', 'id', 'val']
        tab.page.fill('#new-pipe-id', 'id')
        ### Nothing is saved before Register.
        assert _pipe(server, metric)['id'] is None
        tab.page.click('#new-pipe-register')
        tab.page.wait_for_selector('#pipe-detail-title', timeout=60000)
        assert tab.page.url.split('?')[0].endswith(f'/dash/pipes/sql%3Aw7console/{metric}')
        saved = _pipe(server, metric)
        assert saved['id'] is not None
        assert saved['parameters']['columns'] == {'datetime': 'dt', 'id': 'id'}
        assert 'w7parent' in saved['parameters']['fetch']['definition']

        ### Registering it again is refused inline.
        tab.goto('/dash/pipes/new', '#new-pipe-connector')
        tab.page.fill('#new-pipe-connector', 'sql:w7console')
        tab.page.fill('#new-pipe-metric', metric)
        tab.page.click('#new-pipe-register')
        _wait_text(tab.page, '#new-pipe-metric-error', 'already registered')
        ### Missing keys are named.
        tab.page.fill('#new-pipe-metric', '')
        tab.page.click('#new-pipe-register')
        _wait_text(tab.page, '#new-pipe-metric-error', 'Enter the metric')
        assert _errors(tab) == [], _errors(tab)
    finally:
        server.python(f"import meerschaum as mrsm\nmrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console').delete()\n")


def test_register_and_sync_follows_the_first_sync(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    metric = 'w7new_synced'
    server.python(f"import meerschaum as mrsm\nmrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console').delete()\n")
    try:
        tab.login()
        tab.goto('/dash/pipes/new', '#new-pipe-connector')
        tab.page.fill('#new-pipe-connector', 'sql:w7console')
        tab.page.fill('#new-pipe-metric', metric)
        tab.page.evaluate(
            """(text) => {
                const el = document.getElementById('new-pipe-query');
                (el.classList.contains('ace_editor') ? el : el.querySelector('.ace_editor')).env.editor.setValue(text, -1);
            }""",
            "SELECT * FROM w7_raw",
        )
        tab.page.fill('#new-pipe-datetime', 'dt')
        tab.page.click('#new-pipe-register-sync')
        tab.page.wait_for_selector('#pipe-action-panel:not([hidden])', timeout=60000)
        tab.page.wait_for_function(
            "document.getElementById('pipe-action-status').textContent === 'finished'", timeout=120000,
        )
        assert _pipe(server, metric)['rows'] == 2
        assert _errors(tab) == [], _errors(tab)
    finally:
        server.python(f"import meerschaum as mrsm\nmrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console').delete()\n")


@pytest.mark.smoke
def test_the_parameters_editor_keeps_what_was_saved_elsewhere(server, tab):
    """A tag added in another tab stays when the editor saves something else, and can be removed after."""
    metric = 'w7edited'
    change = (
        "import meerschaum as mrsm\n"
        f"pipe = mrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console')\n"
        "pipe.get_parameters(refresh=True)\npipe.parameters['tags'] = {}\nassert pipe.edit()[0]\n"
    )
    made = server.python(
        f"import meerschaum as mrsm\nassert mrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console',"
        " parameters={'columns': {'datetime': 'dt'}, 'tags': ['first']}).register()[0]\n"
    )
    assert made.returncode == 0, made.stderr[-2000:]
    parameters = lambda: _pipe(server, metric)['parameters']
    try:
        tab.login()
        tab.goto(f'/dash/pipes/sql:w7console/{metric}?tab=parameters', '#pipe-edit-toggle')
        tab.page.click('#pipe-edit-toggle')
        update = tab.page.locator('#pipe-detail-content button:text-is("Update")')
        update.wait_for()
        assert server.python(change.format(['first', 'second'])).returncode == 0
        text = {'columns': {'datetime': 'dt', 'id': 'id'}, 'tags': ['first']}
        _set_editor(tab.page, 'parameters-editor', json.dumps(text))
        update.click()
        _wait_text(tab.page, '#pipe-detail-content', 'Successfully edited')
        saved = parameters()
        assert saved['columns'] == text['columns'] and saved['tags'] == ['first', 'second'], saved
        ### The editor then shows what is saved, as JSON still.
        shows = "text => document.querySelector('#pipe-detail-content .ace_editor').env.editor.getValue().includes(text)"
        tab.page.wait_for_function(shows, arg='"second"')
        assert server.python(change.format(['third'])).returncode == 0
        ### The same key changed in both places is refused by name.
        _set_editor(tab.page, 'parameters-editor', json.dumps({**text, 'tags': []}))
        update.click()
        _wait_text(tab.page, '#pipe-detail-content', 'tags')
        _wait_text(tab.page, '#pipe-detail-content', 'also changed elsewhere')
        assert parameters()['tags'] == ['third']
        ### Opened again, it shows the pipe as it is now. YAML and JSON keep what was changed.
        tab.goto(f'/dash/pipes/sql:w7console/{metric}?tab=parameters', '#pipe-edit-toggle')
        tab.page.click('#pipe-edit-toggle')
        update.wait_for()
        tab.page.wait_for_function(shows, arg='- third')
        _set_editor(tab.page, 'parameters-editor', json.dumps({**text, 'tags': []}))
        tab.page.click('#pipe-detail-content button:text-is("YAML")')
        tab.page.wait_for_function(shows, arg='tags: []')
        tab.page.click('#pipe-detail-content button:text-is("JSON")')
        tab.page.wait_for_function(shows, arg='"tags": []')
        update.click()
        _wait_text(tab.page, '#pipe-detail-content', 'Successfully edited')
        assert parameters()['tags'] == []
        assert _errors(tab) == [], _errors(tab)
    finally:
        server.python(f"import meerschaum as mrsm\nmrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console').delete()\n")


def test_the_fetch_editor_saves_only_its_changes(server, tab):
    """The Definition tab of a plugin's pipe: its `fetch` parameters, beside what others saved."""
    metric = 'w7fetch'
    pipe = f"import meerschaum as mrsm\npipe = mrsm.Pipe('plugin:w7none', {metric!r}, instance='sql:w7console')\n"
    made = server.python(pipe + "pipe.parameters = {'fetch': {'station': 1}, 'tags': ['w7fetch']}\nassert pipe.register()[0]\n")
    assert made.returncode == 0, made.stderr[-2000:]
    stored = lambda: json.loads(server.python(
        pipe + "import json\nprint('JSON:' + json.dumps(pipe.get_parameters(refresh=True)))\n"
    ).stdout.split('JSON:')[-1])
    try:
        tab.login()
        tab.goto(f'/dash/pipes/plugin:w7none/{metric}?tab=definition', '#pipe-edit-toggle')
        tab.page.click('#pipe-edit-toggle')
        tab.page.wait_for_selector('#pipe-fetch-update')
        changed = server.python(pipe + "pipe.get_parameters(refresh=True)\npipe.parameters['fetch'] = {'station': 1, 'unit': 'C'}\nassert pipe.edit()[0]\n")
        assert changed.returncode == 0, changed.stderr[-2000:]
        _set_editor(tab.page, 'pipe-fetch-editor', '# nothing')
        tab.page.click('#pipe-fetch-update')
        _wait_text(tab.page, '#pipe-fetch-alert', 'Enter the `fetch` parameters')
        _set_editor(tab.page, 'pipe-fetch-editor', 'station: 2')
        tab.page.click('#pipe-fetch-update')
        _wait_text(tab.page, '#pipe-fetch-alert', 'Successfully edited')
        assert stored() == {'fetch': {'station': 2, 'unit': 'C'}, 'tags': ['w7fetch']}
        tab.page.wait_for_function("document.querySelector('#pipe-fetch-editor').env.editor.getValue().includes('unit: C')")
        assert _errors(tab) == [], _errors(tab)
    finally:
        server.python(pipe + "pipe.delete()\n")


def test_resolved_values_are_shown_but_not_saved(server, tab):
    """
    Show resolved values (and query) is a look at them: saving is refused, and the editor's own
    text, with its changes, comes back.
    """
    metric = 'w7resolved'
    note = 'MRSM{meerschaum:instance}'
    parent = "{{ Pipe('sql:w7console', 'w7resolved_parent', instance='sql:w7console') }}"
    parameters = {'note': note, 'tags': ['w7resolved'], 'sql': f'SELECT 1 AS id FROM {parent}'}
    made = server.python(
        "import meerschaum as mrsm\nassert mrsm.Pipe('sql:w7console', 'w7resolved_parent', instance='sql:w7console').register()[0]\n"
        f"assert mrsm.Pipe('sql:w7console', {metric!r}, instance='sql:w7console', parameters={parameters!r}).register()[0]\n"
    )
    assert made.returncode == 0, made.stderr[-2000:]
    page = tab.page
    try:
        tab.login()
        tab.goto('/dash/terminal', '#get-pipes-button')
        page.click('#get-pipes-button')
        ### Every pipe has a card.
        card = page.locator('.card', has=page.get_by_text(f"Pipe('sql:w7console', '{metric}')", exact=True)).last
        editors = "el => (el.classList.contains('ace_editor') ? el : el.querySelector('.ace_editor')).env.editor"
        shows = f"([el, text]) => ({editors})(el).getValue().includes(text)"
        locked = f"([el, wanted]) => ({editors})(el).getReadOnly() === wanted"
        for title, editor, label, reference, changed, text in (
            ('Parameters', 'parameters-editor', 'Show resolved values', note, 'changed',
             json.dumps({**parameters, 'tags': ['changed']})),
            ('SQL Query', 'sql-editor', 'Show resolved query', parent, 'AS other', f'SELECT 2 AS other FROM {parent}'),
        ):
            card.locator('.accordion-button', has_text=title).click()
            section = card.locator('.accordion-item', has=page.locator(f"[id*='{editor}']")).last
            update = section.get_by_role('button', name='Update')
            update.wait_for()
            ace = section.locator(f"[id*='{editor}']").element_handle()
            page.wait_for_function(shows, arg=[ace, reference])
            page.evaluate(f"([el, text]) => ({editors})(el).setValue(text, -1)", [ace, text])
            page.wait_for_timeout(500)
            switch = section.get_by_label(label)
            switch.click()
            page.wait_for_function(locked, arg=[ace, True])
            page.wait_for_function(f"args => !({shows})(args)", arg=[ace, reference])
            update.click()
            section.get_by_text(f'Turn off {label}').wait_for()
            ### Nor when the editor's own text did not come back, with the switch off.
            unanswered = []
            page.route('**/_dash-update-component*', lambda route: (
                (unanswered.append(1), route.fulfill(status=204))
                if not unanswered and 'resolve-symlinks' in route.request.post_data else route.continue_()
            ))
            section.locator('.alert .btn-close').first.click()
            section.get_by_text(f'Turn off {label}').wait_for(state='detached')
            switch.click()
            assert not switch.is_checked()
            update.click()
            section.get_by_text(f'Turn off {label}').wait_for()
            assert unanswered and page.evaluate(locked, [ace, True])
            switch.click()
            switch.click()
            page.wait_for_function(locked, arg=[ace, False])
            page.unroute('**/_dash-update-component*')
            assert page.evaluate(shows, [ace, reference]) and page.evaluate(shows, [ace, changed])
            update.click()
            section.get_by_text('Successfully edited').wait_for()
        saved = _pipe(server, metric)['parameters']
        assert saved == {'note': note, 'tags': ['changed'], 'sql': text}, saved
        assert _errors(tab) == [], _errors(tab)
    finally:
        server.python(
            "import meerschaum as mrsm\n"
            "for metric in ('w7resolved', 'w7resolved_parent'):\n"
            "    mrsm.Pipe('sql:w7console', metric, instance='sql:w7console').delete()\n"
        )


def test_pipes_pages_fit_a_phone(server, browser):
    result = server.python(MORE_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    context = browser.new_context(viewport={'width': 390, 'height': 844}, has_touch=True, is_mobile=True)
    try:
        tab = Tab(context.new_page(), server.base_url)
        tab.login()
        measure = """() => {
            const small = [...document.querySelectorAll(':is(.pipes-page, .mrsm-page) :is(button, a.btn, summary.btn, input:not([type=checkbox], [type=radio], [aria-hidden=true]), select), #pipe-detail-tabs .nav-link')]
                .filter(el => el.offsetParent !== null)
                .filter(el => el.getBoundingClientRect().height < 43.5)
                .map(el => (el.id || el.className || el.tagName) + ':' + Math.round(el.getBoundingClientRect().height));
            return {overflow: document.documentElement.scrollWidth - document.documentElement.clientWidth, small};
        }"""
        for path, selector in (
            ('/dash/pipes', 'tr.pipes-table-row'),
            (PARENT, '#pipe-overview'),
            (PARENT + '?tab=data', '#pipe-data-table table'),
            ('/dash/pipes/new', '#new-pipe-connector'),
        ):
            tab.goto(path, selector)
            tab.page.wait_for_timeout(500)
            layout = tab.page.evaluate(measure)
            assert layout['overflow'] <= 0, (path, layout)
            assert layout['small'] == [], (path, layout)
        ### The table is a list of cards: no header row, every pipe's keys visible.
        tab.goto('/dash/pipes', 'tr.pipes-table-row')
        assert not tab.page.locator('#pipes-table thead').is_visible()
        ### The filters open under one button, which counts the ones in use.
        button, sort = tab.page.locator('#pipes-filters-button'), tab.page.locator('#pipes-sort-select')
        assert button.inner_text() == 'Filters' and not sort.is_visible()
        button.click()
        assert sort.is_visible() and button.get_attribute('aria-expanded') == 'true'
        tab.page.select_option('#pipes-status-select', 'never')
        tab.page.wait_for_function("document.querySelector('#pipes-filters-button').textContent === 'Filters (1)'")
        layout = tab.page.evaluate(measure)
        assert layout['overflow'] <= 0 and layout['small'] == [], layout
        button.click()
        assert not sort.is_visible()
        assert _errors(tab) == [], _errors(tab)
    finally:
        context.close()


def test_the_search_is_in_the_url_without_a_history_entry_per_word(server, tab):
    result = server.python(MORE_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.goto('/dash/pipes', 'tr.pipes-table-row')
    history = tab.page.evaluate('history.length')
    ### Typing (slower than the box's debounce) updates `?q=` in place.
    tab.page.type('#pipes-search', 'w7odd', delay=350)
    tab.page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length === 6", timeout=30000)
    tab.page.wait_for_function("new URLSearchParams(location.search).get('q') === 'w7odd'", timeout=30000)
    assert tab.page.evaluate('history.length') == history
    ### A filter keeps the search in the URL; the shared link opens the same rows.
    tab.page.select_option('#pipes-status-select', 'never')
    tab.page.wait_for_function(
        "new URLSearchParams(location.search).get('status') === 'never' && "
        "new URLSearchParams(location.search).get('q') === 'w7odd'",
        timeout=30000,
    )
    shared = tab.page.url[len(server.base_url):]
    tab.goto(shared, 'tr.pipes-table-row')
    tab.page.wait_for_function("document.querySelectorAll('tr.pipes-table-row').length === 6", timeout=30000)
    assert tab.page.input_value('#pipes-search') == 'w7odd'
    ### Clearing the box drops it.
    tab.page.fill('#pipes-search', '')
    tab.page.wait_for_function("!new URLSearchParams(location.search).has('q')", timeout=30000)
    assert _errors(tab) == [], _errors(tab)


def test_a_search_from_elsewhere_moves_the_filters_and_drops_the_selection(server, tab):
    """Quick search, Back and Forward change the table's address: its filters and rows follow."""
    result = server.python(MORE_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.goto('/dash/pipes?q=w7table_00', 'tr.pipes-table-row')
    page = tab.page
    rows = lambda count: page.wait_for_function(
        "count => document.querySelectorAll('tr.pipes-table-row').length === count", arg=count, timeout=30000,
    )
    rows(1)
    page.locator('#pipes-table .pipes-select').first.click()
    page.locator('#pipes-bulk-bar').wait_for(state='visible')
    page.evaluate("mrsmNavigate('/dash/pipes?q=w7odd')")
    page.locator('#pipes-bulk-bar').wait_for(state='hidden')
    rows(6)
    assert page.input_value('#pipes-search') == 'w7odd'
    page.go_back()
    rows(1)
    assert page.input_value('#pipes-search') == 'w7table_00'
    page.go_forward()
    rows(6)
    page.evaluate("mrsmNavigate('/dash/pipes?tags=w7tables')")
    rows(12)
    assert page.input_value('#pipes-search') == ''
    assert page.locator('.pipes-active-filter', has_text='w7tables').count() == 1

    ### The answer to Select all is for the rows it was asked from.
    held = []
    def hold(route):
        if 'pipes-select-refs' in (route.request.post_data or '') and not held:
            held.append(route)
        else:
            route.continue_()
    page.route('**/_dash-update-component*', hold)
    _stats_loaded(page)
    page.locator('#pipes-table .pipes-select').first.click()
    page.click('#pipes-select-matching')
    page.wait_for_timeout(300)
    assert held
    page.click('#pipes-clear-selection')
    page.locator('#pipes-bulk-bar').wait_for(state='hidden')
    held.pop().continue_()
    page.wait_for_timeout(1500)
    assert not page.is_visible('#pipes-bulk-bar')
    page.unroute('**/_dash-update-component*')
    assert _errors(tab) == [], _errors(tab)


def test_a_pipe_whose_instance_cannot_be_read_is_not_called_unregistered(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    bodies = []

    def _record(response):
        if response.url.startswith(server.base_url):
            try:
                bodies.append(response.text())
            except Exception:
                pass

    tab.login()
    tab.page.on('response', _record)
    ### `sql:w7secret` refuses connections (the server fixture): the page says so, offers nothing.
    tab.goto('/dash/pipes/demo:x/y?instance=sql:w7secret', '#pipe-detail-tabs')
    _wait_text(tab.page, '#pipe-detail-content', 'Could not read sql:w7secret')
    assert 'not registered' not in tab.page.inner_text('#pipe-detail-content')
    tab.page.wait_for_selector('#pipe-detail-actions', state='hidden')
    assert CONNECTOR_SECRET not in tab.page.content()
    assert not [body for body in bodies if CONNECTOR_SECRET in body]
    ### A pipe that is really not registered offers Register, which fills in New pipe.
    tab.goto('/dash/pipes/sql:w7console/w7missing/w7loc', '#pipe-detail-tabs')
    _wait_text(tab.page, '#pipe-detail-content', 'is not registered.')
    tab.page.wait_for_selector('#pipe-detail-actions', state='hidden')
    tab.page.click('#pipe-detail-register')
    tab.page.wait_for_selector('#new-pipe-connector', timeout=30000)
    assert tab.page.input_value('#new-pipe-connector') == 'sql:w7console'
    assert tab.page.input_value('#new-pipe-metric') == 'w7missing'
    assert tab.page.input_value('#new-pipe-location-key') == 'w7loc'
    assert _pipe(server, 'w7missing')['id'] is None
    ### A registered pipe's actions stay.
    tab.goto(PARENT, '#pipe-overview')
    assert tab.page.locator('#pipe-detail-actions').is_visible()
    assert _errors(tab) == [], _errors(tab)


def test_new_pipe_and_copy_leave_out_the_hosts_own_variables(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.goto('/dash/pipes/new', '#new-pipe-connector')
    connectors = tab.page.eval_on_selector_all('#new-pipe-connectors option', 'nodes => nodes.map(n => n.value)')
    instances = tab.page.eval_on_selector_all('#new-pipe-instance option', 'nodes => nodes.map(n => n.value)')
    tab.goto(PARENT, '#pipe-overview')
    tab.page.click('#pipe-manage-menu .dropdown-toggle')
    tab.page.click('#pipe-manage-copy')
    tab.page.wait_for_selector('#pipe-copy-instance', state='visible')
    copy = tab.page.eval_on_selector_all('#pipe-copy-instance option', 'nodes => nodes.map(n => n.value)')
    for name, values in (('connectors', connectors), ('instances', instances), ('copy', copy)):
        assert 'sql:w7console' in values, (name, values)
        assert not [value for value in values if value.startswith('api:host')], (name, values)
    assert _errors(tab) == [], _errors(tab)
