"""What a Pipeline's page says about its runs, when it reads them, and who may read them."""

from tests.api_host._helpers import AS_VIEWER, check, run_python

DETAIL = '''
FAILED = {'pipe_ref': 'sql:apihosttest|sql:src|orders|None', 'status': 'failed',
          'finished': '2026-01-01T00:00:02+00:00',
          'message': "\\x1b[31mNo table\\x1b[0m\\npostgresql://user:hunter2@db.example/app"}
FIRST = {**FAILED, 'pipe_ref': 'sql:apihosttest|sql:src|customers|None', 'finished': '2026-01-01T00:00:01+00:00'}
BLOCKED = {'pipe_ref': 'sql:apihosttest|sql:src|daily|None', 'status': 'upstream_failed',
           'reason': "not synced because its parent Pipe('sql:src', 'orders') failed"}
DONE = {'pipe_ref': 'sql:apihosttest|sql:src|fine|None', 'status': 'succeeded', 'inserted': 1024, 'updated': 3}
NODES = [FAILED, FIRST, BLOCKED, DONE]
DETAIL = {'summary': {'status': 'failed', 'run': {'run_id': 'r1'}, 'counts': {'failed': 2, 'upstream_failed': 1}},
          'nodes': NODES, 'bars': [{'pipe_ref': node['pipe_ref'], 'status': node['status']} for node in NODES]}
'''


def test_the_failure_names_the_first_failed_pipe_and_masks_credentials(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, DETAIL + '''
from meerschaum.api.dash import pipeline_runs as runs
assert runs.first_failure(DETAIL) is FIRST
notice = str(runs.failure_notice(DETAIL, 'sql:apihosttest'))
assert 'customers' in notice and 'failed first' in notice and 'No table' in notice
assert 'hunter2' not in notice and '\\x1b' not in notice
assert 'run_id=r1' in notice and "'data-run-id': 'r1'" in notice or "data-run-id='r1'" in notice
reasons = runs.node_reasons(DETAIL)
assert reasons[FAILED['pipe_ref']] == 'No table'
assert reasons[BLOCKED['pipe_ref']].startswith('Not synced because its parent')
assert DONE['pipe_ref'] not in reasons
assert runs.changes_text(DONE) == '1,024 inserted, 3 updated' and runs.changes_text(FAILED) == '—'
### Only a failed run has a notice; a pipe the viewer may not see is neither linked nor quoted.
assert runs.failure_notice({**DETAIL, 'summary': {**DETAIL['summary'], 'status': 'succeeded'}}) == []
assert runs.failure_notice(None) == []
hidden = {'pipe_ref': '__hidden__:1', 'status': 'failed', 'hidden': True}
notice = str(runs.failure_notice({**DETAIL, 'nodes': [hidden]}))
assert '/dash/pipes/' not in notice and 'Pre(' not in notice, notice
'''))


def test_the_page_opens_with_what_the_viewer_may_see(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, AS_VIEWER + '''
import json
import meerschaum as mrsm
from meerschaum.core.Pipeline._saved import save_pipeline
from meerschaum.api.dash import pipeline_runs as runs, engine, build_dash_app
build_dash_app()
from meerschaum.api.dash import viewer as viewers
viewers.in_request = lambda: True
from meerschaum.api.dash.pages import pipelines as pages
conn = mrsm.get_connector('sql:apihosttest')
pipe = mrsm.Pipe('fixture', 'opening', instance=conn, parameters={'access': {'visibility': 'everyone'}})
assert pipe.register()[0]
ref = f'{conn}|fixture|opening|None'
save_pipeline('secret-line', [ref], conn, access={'visibility': 'private', 'owner': 'bob'})
read = []
real = engine.get_runs
engine.get_runs = lambda *args, **kwargs: read.append(kwargs) or real(*args, **kwargs)
as_viewer('bob', admin=False, role='editor')
state = runs.opening_state('secret-line', str(conn))
assert state['definition']['targets'] == [ref] and state['run'] is None and read[-1]['viewer'].username == 'bob'
assert state['opened'] == state['definition']['revision']
read.clear()
state = runs.opening_state('secret-line', str(conn), 'runs')
assert state['definition']['targets'] == [ref] and state['opened'] is None and read == []
### Another member, and an anonymous request, get neither the definition nor a look at its runs.
for viewer in (dict(username='alice', admin=False, role='editor'), dict(username=None)):
    as_viewer(**viewer)
    read.clear()
    assert runs.opening_state('secret-line', str(conn)) == {
        'definition': None, 'run': None, 'detail': None, 'props': {}, 'opened': None}
    assert read == []
    layout = json.dumps(pages.detail_layout('secret-line', str(conn)), default=lambda c: c.to_plotly_json())
    assert 'opening' not in layout
'''))


def test_a_running_run_is_read_again_to_be_followed(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, DETAIL + '''
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash import pipeline_runs as runs, access
access.visible_pipelines = lambda *args, **kwargs: {'daily': {'name': 'daily', 'revision': 4}}
runs.instances.get_instance = lambda *args, **kwargs: 'sql:apihosttest'
runs._engine.run_belongs_to_pipeline = lambda *args: True
runs._engine.get_run_detail = lambda *args, **kwargs: DETAIL
for status, opened in (('failed', 4), ('succeeded', 4), ('running', None)):
    runs._engine.get_runs = lambda *args, **kwargs: [{'status': status, 'run': {'run_id': 'r1'}}]
    state = runs.opening_state('daily', 'sql:apihosttest')
    assert state['opened'] == opened, status
    assert state['props']['pipeline-stage-statuses']['data'][DONE['pipe_ref']] == 'succeeded'
    assert state['props']['pipeline-current-run']['data']['run_id'] == 'r1'
### A run that could not be read is read again by the page, which says why.
def broken(*args, **kwargs):
    raise RuntimeError('no')
runs._engine.get_run_detail = broken
assert runs.opening_state('daily', 'sql:apihosttest')['opened'] is None
'''))


def test_runs_are_read_in_full_only_while_they_are_shown(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, AS_VIEWER + DETAIL + '''
from types import SimpleNamespace
import dash
from dash.exceptions import PreventUpdate
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash.callbacks import pipelines as page
as_viewer()
updates = {}
dash.ctx = SimpleNamespace(triggered_id='pipeline-definition')
dash.set_props = lambda id, props: updates.setdefault(id, {}).update(props)
page.instances.get_instance = lambda *args, **kwargs: 'sql:apihosttest'
summary = {**DETAIL['summary'], 'run': {'run_id': 'daily-2026-10-21T10-00-00.123456Z-abcdef01'}}
page._engine.get_runs = lambda *args, **kwargs: [summary]
page._engine.get_run_detail = lambda *args, **kwargs: {**DETAIL, 'summary': summary}
def render(view, store=None):
    return page.render_pipelines('/dash/pipelines/daily', '', {'name': 'daily', 'targets': []}, None, None, [],
        0, 0, store or {}, None, {'session-id': 'x'}, view=view)
gantt, table, alert, store = render('workspace')
assert gantt is table is store is dash.no_update and alert == []
### The canvas and the header are still told; an unchanged selection is not written, or this would run twice.
assert updates['pipeline-stage-statuses']['data'][FAILED['pipe_ref']] == 'failed'
assert 'orders' in updates['pipeline-stage-reasons']['data'][BLOCKED['pipe_ref']]
assert 'Failed' in str(updates['pipeline-last-run']) and 'failed first' in str(updates['pipeline-failure'])
assert 'pipeline-selected-run' not in updates
### The page came with its last run, so its first callback reads nothing; anything newer reads it.
reads, real = [], page._engine.get_runs
page._engine.get_runs = lambda *args, **kwargs: reads.append(1) or real(*args, **kwargs)
try:
    render('workspace', {'opened': 0})
    raise AssertionError('The runs the page came with were read again')
except PreventUpdate:
    assert reads == []
render('workspace', {'opened': 1})
render('runs', {'opened': 0})
page.render_pipelines('/dash/pipelines/daily', '', {'name': 'daily', 'targets': []}, None, None, [],
    1, 0, {'opened': 0}, None, {'session-id': 'x'}, view='workspace')
assert len(reads) == 3
gantt, table, alert, store = render('runs')
assert 'pipelines-nodes-table' in str(gantt) and 'pipelines-runs-table' in str(table)
### The next look at the same run changes the figures and tables in place.
dash.ctx.triggered_id = 'pipeline-run-tick'
gantt, table, *_ = render('runs', {**store, 'fingerprint': 'older'})
assert gantt is table is dash.no_update
assert updates['pipelines-gantt-figure']['data']['data'] and updates['pipelines-nodes-table']['children']
for viewer in (dict(username=None), dict(username='guest', admin=False, role=None, permissions=[])):
    as_viewer(**viewer)
    updates.clear()
    for call in (lambda: render('runs'), lambda: render('workspace')):
        try:
            call()
            raise AssertionError('Runs were read without a right to')
        except PreventUpdate:
            assert updates == {}
try:
    page.render_events({'run_id': 'r1'}, 0, None, '', {}, view='workspace')
    raise AssertionError('Events were read while Runs is closed')
except PreventUpdate:
    pass
'''))


def test_explore_lists_and_draws_only_visible_pipes(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, AS_VIEWER + '''
from urllib.parse import urlencode
from dash.exceptions import PreventUpdate
import meerschaum as mrsm
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash.callbacks import pipeline_pages as pages
conn = mrsm.get_connector('sql:apihosttest')
for metric, rights in (('open', {'visibility': 'everyone'}), ('closed', {'visibility': 'private', 'owner': 'bob'})):
    assert mrsm.Pipe('explore', metric, instance=conn, parameters={'access': rights}).register()[0]
ref = lambda metric: f'{conn}|explore|{metric}|None'
path = '/dash/pipelines/explore'
as_viewer('alice', admin=False, role='viewer')
listed = [option['value'] for option in pages.list_explore_pipes(path, '', None, {'session-id': 'x'})]
assert ref('open') in listed and ref('closed') not in listed
hidden = {'display': 'none'}
canvas, opened, open_style, saved, save_style = pages.render_explore(path, '?' + urlencode({'pipe': ref('open')}), {})
assert 'pipeline-canvas-world' in str(canvas) and opened and open_style == {}
assert save_style == hidden, 'A viewer may not register pipes'
canvas, opened, open_style, saved, save_style = pages.render_explore(path, '?' + urlencode({'pipe': ref('closed')}), {})
assert 'pipeline-canvas-world' not in str(canvas) and opened is None and open_style == save_style == hidden
canvas, *actions = pages.render_explore(path, '', {})
assert 'Choose a pipe' in str(canvas) and actions == [None, hidden, None, hidden]
as_viewer(None)
for call in (lambda: pages.list_explore_pipes(path, '', None, {}), lambda: pages.render_explore(path, '', {})):
    try:
        call()
        raise AssertionError('Explore answered an anonymous request')
    except PreventUpdate:
        pass
'''))
