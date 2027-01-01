"""Dashboard pipe cards, pipe data and lineage edits, and Pipeline graphs and runs."""

import json

import pytest

from tests.console._page_interactions import SETUP_PIPES, _errors, _open_lineage, _set_editor, _wait_text

pytestmark = pytest.mark.console


def test_dashboard_dropdowns_list_the_registered_pipes(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.page.click('#connector-keys-dropdown')
    tab.page.wait_for_selector('.Select-option, .dash-dropdown-option, [role=option]')
    options = tab.page.locator('[role=option]').all_inner_texts()
    assert any('sql:w7console' in option for option in options), options
    assert _errors(tab) == [], _errors(tab)


def test_dashboard_pipes_button_lists_cards_and_sections(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.page.click('#get-pipes-button')
    tab.page.wait_for_selector('.card-title:has-text("w7parent")')
    titles = tab.page.locator('.card-title').all_inner_texts()
    assert any('w7parent' in t for t in titles) and any('w7child' in t for t in titles)
    assert _errors(tab) == [], _errors(tab)

    ### A pipe's page: each tab loads when it opens (`tests/console/test_pipes_pages.py`).
    tab.goto('/dash/pipes/sql:w7console/w7parent', '#pipe-detail-tabs')
    for title, expect in (
        ('Overview', 'Database type'),
        ('Data', 'Rows'),
        ('Parameters', 'columns'),
        ('Definition', 'SELECT'),
        ('Lineage', 'w7child'),
    ):
        tab.page.click(f'#pipe-detail-tabs .nav-link:text-is("{title}")')
        _wait_text(tab.page, '#pipe-detail-content', expect)
    assert _errors(tab) == [], _errors(tab)


def test_pipe_page_runs_queries_and_edits(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    tab.goto('/dash/pipes/sql:w7console/w7parent', '#pipe-detail-tabs')

    tab.page.click('#pipe-detail-tabs .nav-link:text-is("Data")')
    _wait_text(tab.page, '#pipe-data-table', '2026-01-02')
    tab.page.click('#pipe-data-filter-menu > summary')
    tab.page.select_option('#pipe-data-filter-column', 'id')
    tab.page.fill('#pipe-data-filter-value', '2')
    tab.page.click('#pipe-data-filter-add')
    _wait_text(tab.page, '#pipe-data-summary', '1–1 of 1')

    ### Sync rows (the Data tab in Edit mode): one new row.
    tab.page.click('#pipe-edit-toggle')
    tab.page.wait_for_selector('#pipe-detail-content [id*="sync-editor"]')
    _set_editor(tab.page, 'sync-editor', json.dumps([{'dt': '2026-02-01 00:00:00', 'id': 3, 'val': 9.5}]))
    tab.page.click('#pipe-detail-content button:text-is("Sync rows")')
    _wait_text(tab.page, '#pipe-detail-content', 'Inserted 1')

    ### Parameters (in Edit mode): edit and save.
    tab.page.click('#pipe-detail-tabs .nav-link:text-is("Parameters")')
    tab.page.wait_for_selector('#pipe-detail-content button:text-is("Update")')
    parameters = {
        'columns': {'datetime': 'dt', 'id': 'id'},
        'fetch': {'definition': 'SELECT * FROM w7_raw'},
        'tags': ['dash-edit'],
    }
    _set_editor(tab.page, 'parameters-editor', json.dumps(parameters))
    tab.page.click('#pipe-detail-content button:text-is("Update")')
    _wait_text(tab.page, '#pipe-detail-content', 'Successfully edited')
    ### Done leaves Edit mode: nothing is editable.
    tab.page.click('#pipe-edit-toggle')
    tab.page.wait_for_function("document.getElementById('pipe-edit-toggle').textContent === 'Edit'")
    tab.page.wait_for_selector('#pipe-detail-content button:text-is("Update")', state='detached')
    saved = server.python(
        "import meerschaum as mrsm, json\n"
        "pipe = mrsm.Pipe('sql:w7console', 'w7parent', instance='sql:w7console')\n"
        "print('JSON:' + json.dumps({'rows': pipe.get_rowcount(), 'tags': pipe.tags}))\n"
    )
    out = json.loads([l for l in saved.stdout.splitlines() if l.startswith('JSON:')][-1][5:])
    assert out['rows'] == 3 and out['tags'] == ['dash-edit']
    assert _errors(tab) == [], _errors(tab)


def test_pipe_page_shows_parents_and_children(server, tab):
    result = server.python(SETUP_PIPES)
    assert result.returncode == 0, result.stderr[-2000:]
    tab.login()
    _open_lineage(tab, '/dash/pipes/sql:w7console/w7child')
    assert 'w7child' in tab.page.inner_text('#pipe-lineage .pipe-lineage-this')
    ### The parent links to its own page; the graph opens in the Pipelines explorer.
    href = tab.page.locator('#pipe-detail-content a:has-text("w7parent")').get_attribute('href')
    assert href.startswith('/dash/pipes/sql%3Aw7console/w7parent')
    explore = tab.page.locator('#pipe-detail-content a:has-text("Explore graph")').get_attribute('href')
    assert explore.startswith('/dash/pipelines/explore?pipe=')

    _open_lineage(tab, '/dash/pipes/sql:w7console/w7parent')
    ### A pipe with no parents shows its children.
    tab.page.click('#pipe-lineage a:has-text("w7child")')
    tab.page.wait_for_url('**/dash/pipes/sql%3Aw7console/w7child?*')
    assert _errors(tab) == [], _errors(tab)


def test_pipe_page_adds_and_removes_parents_and_children(server, tab):
    result = server.python(SETUP_PIPES + """
for mk in ('w7rel_a', 'w7rel_b'):
    pipe = mrsm.Pipe('w7rel', mk, instance='sql:w7console')
    if pipe.get_id() is None:
        assert pipe.register()[0]
""")
    assert result.returncode == 0, result.stderr[-2000:]
    saved_code = (
        "import meerschaum as mrsm, json\n"
        "pipe = mrsm.Pipe('w7rel', 'w7rel_a', instance='sql:w7console')\n"
        "print('JSON:' + json.dumps(pipe.get_parameters(apply_symlinks=False, refresh=True)))\n"
    )

    def saved() -> dict:
        out = server.python(saved_code)
        return json.loads([l for l in out.stdout.splitlines() if l.startswith('JSON:')][-1][5:])

    try:
        tab.login()
        _open_lineage(tab, '/dash/pipes/w7rel/w7rel_a')
        _wait_text(tab.page, '#pipe-detail-content', 'No parents or children')
        ### Parents and children are edited in Edit mode only.
        assert tab.page.locator('#pipe-detail-content .pipe-relation-add-dropdown').count() == 0
        tab.page.click('#pipe-edit-toggle')
        tab.page.wait_for_selector('#pipe-detail-content .pipe-relation-add-dropdown')
        tab.page.click('#pipe-detail-content a.nav-link:has-text("Children")')
        tab.page.click('#pipe-detail-content .tab-pane.active .pipe-relation-add-dropdown')
        tab.page.keyboard.type('w7rel_b')
        tab.page.locator('[role=option]', has_text="Pipe('w7rel', 'w7rel_b')").first.click()
        _wait_text(tab.page, '#pipe-detail-content', 'Children (1)')
        _wait_text(tab.page, '#pipe-detail-content .tab-pane.active', 'w7rel_b')
        assert saved().get('children') == ["Pipe('w7rel', 'w7rel_b')"]

        tab.page.click('#pipe-detail-content .tab-pane.active .pipe-relation-remove-button')
        _wait_text(tab.page, '#pipe-detail-content', 'Children (0)')
        assert 'children' not in saved()

        ### A `{{ Pipe() }}` template edge has no remove button.
        _open_lineage(tab, '/dash/pipes/sql:w7console/w7child')
        tab.page.click('#pipe-edit-toggle')
        tab.page.wait_for_selector('#pipe-detail-content .pipe-relation-add-dropdown')
        _wait_text(tab.page, '#pipe-detail-content', 'Parents (1)')
        assert tab.page.locator(
            '#pipe-detail-content .tab-pane.active .pipe-relation-remove-button'
        ).count() == 0
        assert _errors(tab) == [], _errors(tab)
    finally:
        server.python(
            "import meerschaum as mrsm\n"
            "for mk in ('w7rel_a', 'w7rel_b'):\n"
            "    mrsm.Pipe('w7rel', mk, instance='sql:w7console').delete()\n"
        )


def test_pipelines_page_graph_gantt_and_runs(server, tab):
    result = server.python(SETUP_PIPES + "\nfrom meerschaum.core.Pipeline._saved import save_pipeline\n"
        "save_pipeline('graph-test', ['sql:w7console|sql:w7console|w7parent|None', "
        "'sql:w7console|sql:w7console|w7child|None'], 'sql:w7console')\n")
    assert result.returncode == 0, result.stderr[-2000:]
    sync = server.mrsm('sync', 'pipelines', 'graph-test', '-i', 'sql:w7console', '--nopretty')
    assert sync.returncode == 0, sync.stdout[-1500:] + sync.stderr[-1500:]

    tab.login()
    tab.goto('/dash/pipelines/graph-test', '#pipelines-graph-div')
    tab.page.wait_for_selector('.pipeline-stage', timeout=60000)
    assert tab.page.locator('.pipeline-stage').count() == 2
    assert "Pipe(" in tab.page.inner_text('.pipeline-stage >> nth=0')
    tab.page.locator('.pipeline-stage').first.click()
    tab.page.wait_for_selector('#pipeline-query-view', timeout=30000)
    assert tab.page.locator('#pipeline-inspector .pipeline-open-pipe').count() == 1
    tab.page.locator('#pipeline-fit').click()
    assert tab.page.locator('#pipeline-canvas svg path').count() == 2
    ### Runs are a separate mounted view, with the latest execution beneath the list.
    tab.page.locator('#pipeline-view-runs').click()
    ### The Gantt chart of the latest run, and its nodes.
    tab.page.wait_for_selector('#pipelines-gantt .barlayer .point', timeout=60000)
    assert tab.page.locator('#pipelines-gantt .barlayer .point').count() >= 1
    assert tab.page.text_content('#pipeline-run-title').startswith('Run ')
    assert tab.page.locator('#pipelines-nodes-table tbody tr').count() == 2
    assert 'Succeeded' in tab.page.inner_text('#pipelines-nodes-table tbody')
    ### The runs table and the run's events.
    assert tab.page.locator('#pipelines-runs-table tbody tr').count() >= 1
    assert 'Succeeded' in tab.page.inner_text('#pipelines-runs-table tbody tr')
    _wait_text(tab.page, '#pipelines-events-pre', 'Run started', timeout=30000)
    events = tab.page.inner_text('#pipelines-events-pre')
    assert 'w7parent' in events and 'w7child' in events

    ### A sync while the page is open appears without a reload (the page refreshes itself).
    before = tab.page.locator('#pipelines-runs-table tbody tr').count()
    again = server.mrsm('sync', 'pipelines', 'graph-test', '-i', 'sql:w7console', '--nopretty')
    assert again.returncode == 0, again.stdout[-1500:] + again.stderr[-1500:]
    tab.page.wait_for_function(
        "(n) => document.querySelectorAll('#pipelines-runs-table tbody tr').length > n",
        arg=before,
        timeout=60000,
    )
    ### Filtering the runs by status (the filters live in the URL).
    tab.goto('/dash/pipelines/graph-test?status=failed', '#pipelines-runs-div')
    _wait_text(tab.page, '#pipelines-runs-div', 'No runs match')
    assert _errors(tab) == [], _errors(tab)
