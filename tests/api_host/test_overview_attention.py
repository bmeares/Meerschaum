"""The Overview's Needs attention list: what it groups, whom it shows what, and who may retry."""

import json

from tests.api_host._helpers import SIGN_IN, run_python, check, extract_json


#: Rows without an instance: `status(...)`, `job(...)` and `node(...)` as the reads return them.
SHAPES = '''
import json
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone
from meerschaum.api.dash import attention, overview
from meerschaum.api.dash.access import make_viewer
now = datetime.now(timezone.utc)
ago = lambda minutes: (now - timedelta(minutes=minutes)).isoformat()
I = 'sql:apihosttest'
ref = lambda metric: f'{I}|src|{metric}|None'
title = lambda metric: f"Pipe('src', '{metric}', instance='{I}')"
def status(minutes=5, failures=1, message='boom', **fields):
    return {'consecutive_failures': failures, 'success': not failures, 'message': message,
            'last_failure': ago(minutes) if failures else None, 'last_success': ago(600), **fields}
def job(name, state='failing', status='stopped', result=(False, 'boom'), sysargs=(), **health):
    return SimpleNamespace(name=name, status=status, result=result, sysargs=list(sysargs), ended=now,
                           health={'state': state, **health})
def node(metric, status, parent=None, run_id='r1', minutes=4):
    return {'run_id': run_id, 'run_started': ago(minutes), 'pipe_ref': ref(metric), 'status': status,
            'reason': f'not synced because its parent {title(parent)} failed' if parent else ''}
registrations = lambda *metrics: [('src', metric, None, {}) for metric in metrics]
dump = lambda value: json.dumps(value, cls=__import__('plotly').utils.PlotlyJSONEncoder)
'''


def test_one_root_cause_is_one_row(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, SHAPES + '''
admin = make_viewer('root', admin=True)
statuses = {ref('raw'): status(5, 3), ref('other'): status(1), ref('fine'): status(failures=0),
            ref('clean'): status(failures=0), ref('totals'): status(failures=0),
            ref('back'): status(failures=0, last_success=ago(1))}
nodes = [node('raw', 'failed'), node('clean', 'upstream_failed', 'raw'),
         node('totals', 'upstream_failed', 'clean'), node('back', 'upstream_failed', 'raw')]
pipelines = {
    'daily': {'status': 'failed', 'run_id': 'r1', 'started': ago(4), 'last_success': None, 'failures': 2},
    'alone': {'status': 'failed', 'run_id': 'r9', 'started': ago(3), 'last_success': None, 'failures': 1},
    'good': {'status': 'succeeded', 'run_id': 'r2', 'started': ago(3), 'last_success': ago(3)},
}
jobs = {
    'names-it': job('names-it', result=(False, f"Failed:\\n- {title('raw')}: boom")),
    'flags': job('flags', result=(False, '(0 succeeded, 1 failed).'), sysargs=['sync', 'pipes', '-m', 'raw']),
    'stuck': job('stuck', state='stalled', status='running', last_lap=ago(90), message='no lap'),
    'unrelated': job('unrelated', result=(False, 'disk full')),
    'fine': job('fine', state='healthy', status='running', result=(True, '')),
}
items = attention.collect(admin, I, registrations('raw', 'other', 'fine', 'clean', 'totals', 'back'),
                          statuses, pipelines, jobs, nodes)
rows = {item['name']: item for item in items}
assert set(rows) == {ref('raw'), ref('other'), 'alone', 'stuck', 'unrelated'}, list(rows)
### A grandchild is held back by the pipe at the root; one that synced since is not.
affected = [(entry['kind'], entry['name']) for entry in rows[ref('raw')]['affected']]
assert affected == [('pipe', ref('clean')), ('pipe', ref('totals')), ('pipeline', 'daily'),
                    ('job', 'names-it'), ('job', 'flags')], affected
assert attention.affected_text(rows[ref('raw')]['affected']) == 'Affects 2 pipes, 1 Pipeline, 2 jobs'
assert rows[ref('raw')]['failures'] == 3 and rows['stuck']['state'] == 'stalled'
### Newest failure first.
order = [item['name'] for item in items]
assert order.index(ref('other')) < order.index('alone') < order.index(ref('raw')) < order.index('stuck'), order

### A root the viewer may not see is not named: what it held back is a row of its own.
hidden = attention.collect(admin, I, registrations('clean'), statuses, {}, {}, nodes)
assert [(item['name'], item['state'], item['affected']) for item in hidden] == [(ref('clean'), 'upstream_failed', [])]
'''))


def test_the_list_is_bounded_and_calm_when_nothing_fails(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, SHAPES + '''
items = [attention._item('pipe', ref(f'p{i}'), 'failing', error='Traceback\\nline two', failures=1,
                         last_failure=ago(i), retry=True) for i in range(attention.MAX_ITEMS)]
page = dump(attention.build_attention(items, {'pipe': 41, 'job': 0}, I))
assert page.count('"overview-retry"') and page.count('"kind": "pipe"') == attention.MAX_ITEMS
assert 'All 41 failing pipes' in page and '/dash/pipes?status=failing&instance=sql%3Aapihosttest' in page
assert 'overview-more-job' not in page
### The first line shows, the full error opens in place.
assert '"children": "Traceback"' in page and 'Traceback\\\\nline two' in page
calm = dump(attention.build_attention([], {}))
assert 'Everything is running' in calm and 'overview-attention-table' not in calm

assert attention.first_line('It took 2 s\\nFailed:\\n- the reason\\n- another') == 'the reason'
assert attention.first_line('No data were fetched for X.\\nCould not determine a definition.') == 'Could not determine a definition.'
assert attention.first_line('No data were fetched for X.\\nFailed to fetch from sql:shop:\\n    locked') == 'Failed to fetch from sql:shop: locked'
assert attention.first_line('No data were fetched for X.') == 'No data were fetched for X.'
assert attention.first_line('\\n\\n  one\\ntwo') == 'one' and attention.first_line('') == ''
secret = attention.clean_error('\\x1b[31mcannot connect to postgresql://bob:hunter2@db/x\\x1b[0m')
assert 'hunter2' not in secret and '\\x1b' not in secret and 'cannot connect' in secret

### No pipes, or none the viewer may see: nothing is said to run.
from meerschaum.api.dash.callbacks.overview import build_overview
none = {'total': 0, 'ok': 0, 'failing': 0, 'unrecorded': 0}
assert build_overview({'pipes': none, 'attention': ([], {})})['attention'] is None
assert build_overview({'attention': ([], {})})['attention'] is None
assert 'Everything is running' in dump(build_overview({'pipes': {**none, 'total': 1, 'ok': 1}, 'attention': ([], {})})['attention'])
'''))


def test_a_row_follows_its_retry(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, SHAPES + '''
import time
item = lambda **kw: attention._item('pipe', ref('raw'), 'failing', error='boom', retry=True, **kw)
known = lambda kind, name: name in (ref('raw'), 'nightly')
key = attention.retry_key('pipe', ref('raw'))
t = time.time()
label = lambda entry, items: [(row['state'], row['label'], row['note']) for row in attention.with_retries(items, {key: entry}, known)]
running = {'job': 'execute-1', 'started': t}
done = {'started': t, 'done': t, 'success': True, 'ran': True, 'message': ''}
assert label(running, [item()]) == [('running', 'Syncing', None)]
### It recovered: the row stays to say so, then goes.
assert label(done, []) == [('succeeded', 'Synced', None)]
assert label({**done, 'done': t - attention.RESULT_SECONDS - 1}, []) == []
assert label({**done, 'success': False}, [item()]) == [('failing', 'Failed again', None)]
assert label({'started': t, 'done': t, 'success': False, 'message': 'locked'}, [item()]) == [('failing', None, 'locked')]
### While it runs a row has no button.
assert '"overview-retry"' not in dump(attention.build_row(attention.with_retries([item()], {key: running}, known)[0]))
assert '"overview-retry"' in dump(attention.build_row(item()))

### The store is the browser's: a name the viewer does not have is not shown, whatever it claims.
for entry in (running, done):
    assert attention.with_retries([], {'pipe:' + ref('hidden'): entry, 'job:other': entry}, known) == []
for broken in (None, [], 'x', {'x': 1}, {key: None}, {key: {'done': 'x', 'started': []}}):
    attention.with_retries([item()], broken, known)

### Following it: the run's job ends, is not there yet, or never appears.
jobs = {'execute-1': SimpleNamespace(status='running', result=(True, ''))}
overview.list_jobs = lambda viewer: jobs
follow = lambda entry: attention.follow(None, {key: entry}).get(key)
assert follow(running) == running
jobs['execute-1'] = SimpleNamespace(status='stopped', result=(False, 'PRIVATE ERROR'))
ended = follow(running)
assert ended['success'] is False and ended['done'] and 'PRIVATE' not in str(ended), ended
jobs.clear()
assert follow(running) == running and follow({**running, 'started': t - 60}) is None
'''))


#: Pipes that all fail, a Pipeline and a job, as an administrator, a viewer (reads only), an editor
#: outside the pipes' team, the team's manager and a session without permissions see them.
FAILING = SIGN_IN + '''
import json
from datetime import datetime, timezone
from types import SimpleNamespace
import plotly.utils
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.core.Pipeline._saved import save_pipeline
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash import access, attention, engine, execute, jobs as job_pages, overview, _server_jobs
from meerschaum.api.dash.callbacks import overview as callbacks
conn = get_api_connector()
I = str(conn)
SESSIONS = {
    'admin': sign_in('oa-admin', user_type='admin'),
    'viewer': sign_in('oa-viewer', role='viewer'),
    'editor': sign_in('oa-editor'),
    'manager': sign_in('oa-manager', teams={'data': 'manager'}),
    'nobody': sign_in('oa-nobody', role='custom', permissions=[]),
    'anonymous': {'session-id': '00000000-0000-4000-8000-000000000000'},
}
def make(metric, rights, **parameters):
    pipe = mrsm.Pipe('oa', metric, instance=conn, parameters={'access': rights, **parameters})
    if pipe.get_id() is None:
        assert pipe.register()[0]
    return f'{I}|oa|{metric}|None'
### `hidden_source` is the data team's alone, `others` everyone's to see but not to change.
hidden = make('hidden_source', {'team': 'data'})
shared = make('shared', {'owner': 'oa-editor', 'visibility': 'everyone'})
other = make('others', {'team': 'data', 'visibility': 'everyone', 'edit': 'owner'})
save_pipeline('oa-shared', [shared], conn, access={'visibility': 'everyone'})
save_pipeline('oa-mixed', [shared, hidden], conn, access={'visibility': 'everyone'})
now = datetime.now(timezone.utc).isoformat()
TITLE = "Pipe('oa', 'hidden_source', instance='" + I + "')"
overview.get_sync_statuses = lambda instance, strict=False: {
    name: {'consecutive_failures': 2, 'success': False, 'last_failure': now, 'last_success': None,
           'message': f'{name.split("|")[2]} failed after {TITLE}'}
    for name in (hidden, shared, other)
}
engine.get_engine_health = lambda *args, **kwargs: {'nodes': []}
overview._get_runs = lambda *args, **kwargs: []
overview._get_run_activity = lambda *args, **kwargs: {}
JOBS = {'oa-job': SimpleNamespace(name='oa-job', status='stopped', result=(False, 'JOB OUTPUT'),
                                  health={'state': 'failing'}, sysargs=[], ended=None, daemon=SimpleNamespace(properties={}))}
overview.list_jobs = lambda viewer: access.filter_jobs(viewer, JOBS)
dump = lambda value: json.dumps(value, cls=plotly.utils.PlotlyJSONEncoder)
def attention_of(who, retries=None):
    viewer = access.resolve_viewer(SESSIONS[who])
    parts = callbacks.build_overview(callbacks.read_overview(conn, viewer, SESSIONS[who], retries))
    return parts, dump(parts['attention'])
def buttons(page):
    found = []
    def visit(value):
        if isinstance(value, list):
            for item in value: visit(item)
        elif isinstance(value, dict):
            if isinstance(value.get('id'), dict) and value['id'].get('type') == 'overview-retry':
                found.append(value['id']['kind'] + ':' + value['id']['name'].replace(I + '|oa|', '').replace('|None', ''))
            for item in value.values(): visit(item)
    visit(json.loads(page))
    return sorted(found)
'''


def test_each_viewer_reads_and_may_retry_only_what_their_rights_allow(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, FAILING + '''
out = {}
for who in ('admin', 'viewer', 'editor', 'manager', 'nobody'):
    parts, page = attention_of(who)
    out[who] = {
        'hidden': 'hidden_source' in dump(parts), 'shared': 'shared failed' in page, 'job': 'oa-job' in page,
        'output': 'JOB OUTPUT' in page, 'buttons': buttons(page), 'anonymized': 'a hidden pipe' in page,
    }
### A forged store of retries shows nothing hidden either.
import time
entry = {'started': time.time(), 'done': time.time(), 'success': True, 'ran': True}
_, forged = attention_of('viewer', {'pipe:' + hidden: entry, 'pipe:' + hidden + 'x': {'job': 'x', 'started': time.time()}})
out['forged'] = 'hidden_source' in forged
print('JSON:' + json.dumps(out))
'''))
    ### Retry all is for those who may retry two of the pipes.
    assert out['admin']['buttons'] == ['all:pipes', 'job:oa-job', 'pipe:hidden_source', 'pipe:others', 'pipe:shared'], out['admin']
    assert out['admin']['hidden'] and out['admin']['output']
    ### A viewer reads the errors of what they see, without the hidden pipe's name in them.
    assert out['viewer'] == {'hidden': False, 'shared': True, 'job': out['viewer']['job'],
                             'output': out['viewer']['output'], 'buttons': [], 'anonymized': True}
    ### An editor retries what they may change, not everything they see.
    assert 'pipe:shared' in out['editor']['buttons'] and 'pipe:others' not in out['editor']['buttons']
    assert not out['editor']['hidden'] and out['editor']['anonymized']
    assert out['manager']['hidden'] and 'pipe:hidden_source' in out['manager']['buttons']
    assert out['nobody'] == {'hidden': False, 'shared': False, 'job': False, 'output': False,
                             'buttons': [], 'anonymized': False}
    assert out['forged'] is False


def test_a_forged_retry_is_refused_on_the_server(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, FAILING + '''
import dash
from dash._callback_context import context_value
from dash._utils import AttributeDict
from dash.exceptions import PreventUpdate
ran = []
def run_action(sysargs, username, metadata=None):
    ran.append([username, *sysargs])
    return {'success': True, 'msg': '', 'job': 'execute-1', 'stream': None}
execute.run_action = run_action
_server_jobs.job_action = lambda name, action, username: (ran.append([username, action, name]) or (True, ''))

def click(who, kind, name, value=1, retries=None):
    """The callback as the browser would call it, with an id of its choosing: (its entry, what ran)."""
    ran.clear()
    prop = json.dumps({'kind': kind, 'name': name, 'type': 'overview-retry'}, separators=(',', ':'))
    context_value.set(AttributeDict(triggered_inputs=[{'prop_id': prop + '.n_clicks', 'value': value}]))
    try:
        store, disabled, _, _ = callbacks.retry_row(
            [value], 0, [{'kind': kind, 'name': name}], retries, None, {'instance': I}, SESSIONS[who])
    except PreventUpdate:
        return ['prevented', None, list(ran)]
    entry = (retries if store is dash.no_update else store)[attention.retry_key(kind, name)]
    return ['started' if entry.get('job') else entry.get('success'), entry.get('message'), list(ran)]

out = {
    'pipe': {who: click(who, 'pipe', shared) for who in ('admin', 'editor', 'viewer', 'nobody', 'anonymous')},
    'hidden': {who: click(who, 'pipe', hidden) for who in ('viewer', 'editor', 'manager')},
    'others': click('editor', 'pipe', other),
    'pipeline': {who: click(who, 'pipeline', 'oa-shared') for who in ('editor', 'viewer', 'nobody')},
    'mixed': click('editor', 'pipeline', 'oa-mixed'),
    'job': {who: click(who, 'job', 'oa-job') for who in ('admin', 'viewer', 'nobody')},
    'made_up': [click('admin', kind, name) for kind, name in (
        ('pipe', f'{I}|oa|missing|None'), ('pipe', f'{I}|mrsm|pipeline|oa-shared'), ('pipe', 'x'),
        ('job', 'missing'), ('shell', 'rm -rf /'))],
    'redrawn': click('admin', 'pipe', shared, value=None),
    'twice': click('admin', 'pipe', shared, retries={
        attention.retry_key('pipe', shared): {'job': 'execute-0', 'started': __import__('time').time()}}),
}
print('JSON:' + json.dumps(out))
'''))
    sync = ['sync', 'pipes']
    for who in ('admin', 'editor'):
        state, _, ran = out['pipe'][who]
        assert state == 'started' and len(ran) == 1 and ran[0][:3] == [f'oa-{who}', *sync], out['pipe'][who]
        assert 'shared' in ran[0]
    state, message, ran = out['pipe']['viewer']
    assert state is False and message and ran == []
    ### Someone without permissions learns nothing; a session that is gone gets no answer.
    assert out['pipe']['nobody'][0] is False and out['pipe']['nobody'][2] == []
    assert out['pipe']['anonymous'] == ['prevented', None, []]

    ### A hidden pipe answers like one that does not exist.
    for who in ('viewer', 'editor'):
        assert out['hidden'][who] == [False, 'This pipe is not available.', []], who
    assert out['hidden']['manager'][0] == 'started'
    assert out['others'][0] is False and out['others'][2] == []

    state, _, ran = out['pipeline']['editor']
    assert state == 'started' and ran[0][:4] == ['oa-editor', 'sync', 'pipelines', 'oa-shared']
    for refused in (out['pipeline']['viewer'], out['pipeline']['nobody'], out['mixed']):
        assert refused[0] is False and refused[2] == [], refused
    assert 'hidden_source' not in json.dumps(out['mixed'])

    assert out['job']['admin'] == [True, '', [['oa-admin', 'start', 'oa-job']]]
    for who in ('viewer', 'nobody'):
        assert out['job'][who][0] is False and out['job'][who][2] == [], who
    for refused in out['made_up']:
        assert refused[0] is False and refused[2] == [], refused
    ### A row drawn anew fires its button without a click; a retry that runs is not started twice.
    assert out['redrawn'] == ['prevented', None, []]
    assert out['twice'][0] == 'started' and out['twice'][2] == []


def test_a_row_does_not_repeat_its_pipes_name(sandbox):
    """The shown line leaves the pipe's own name out; the details keep the whole message."""
    root, plugins = sandbox
    check(run_python(root, plugins, SHAPES + '''
def shown(message, kind='pipe', name=ref('raw')):
    return attention.shown_error(attention._item(kind, name, 'failing', error=message))
raw = "Pipe('src', 'raw')"
assert shown(f"{raw} does not have a valid connector.") == 'Does not have a valid connector.'
assert shown(f"{title('raw')}: no such table: x") == 'No such table: x'
assert shown(f"Could not stage new data for {title('raw')} from its query.") == 'Could not stage new data for this pipe from its query.'
### Another pipe's name stays, also one which begins like this pipe's; so does a line without any.
assert shown("Pipe('src', 'raw_two') failed.") == "Pipe('src', 'raw_two') failed."
assert shown('no such table: x') == 'no such table: x'
assert shown(f"{raw} failed", kind='job', name='nightly') == f"{raw} failed"
item = attention._item('pipe', ref('raw'), 'failing', error=f"{title('raw')}: boom", retry=True)
row = dump(attention.build_row(item))
assert '"children": "Boom"' in row and "instance='" in row, row
'''))


def test_retry_all_needs_two_pipes_that_can_be_retried(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, SHAPES + '''
def offered(*items):
    return '"kind": "all"' in dump(attention.build_attention(list(items), {}, I))
pipe = lambda metric, state='failing', retry=True: attention._item('pipe', ref(metric), state, error='x', retry=retry)
job_row = attention._item('job', 'nightly', 'failing', error='x', retry=True)
assert offered(pipe('a'), pipe('b'))
assert not offered(pipe('a')) and not offered(pipe('a'), job_row) and not offered(job_row, job_row)
assert not offered(pipe('a'), pipe('b', retry=False)) and not offered(pipe('a'), pipe('b', state='upstream_failed'))

### What it syncs: the listed pipes that failed by themselves, then what waited on them.
admin = make_viewer('root', admin=True)
statuses = {ref('raw'): status(5, 3), ref('other'): status(1), ref('unlisted'): status(1), ref('clean'): status(failures=0)}
nodes = [node('raw', 'failed'), node('clean', 'upstream_failed', 'raw')]
known = registrations('raw', 'other', 'unlisted', 'clean')
listed = [ref('raw'), ref('other'), ref('missing'), 'x']
failed, waiting = attention.failed_pipes(admin, I, known, statuses, nodes, listed)
assert set(failed) == {ref('raw'), ref('other')} and waiting == [ref('clean')], (failed, waiting)
### One which recovered meanwhile is not synced again.
assert attention.failed_pipes(admin, I, known, {**statuses, ref('raw'): status(failures=0)}, [], listed)[0] == [ref('other')]

### One job for several pipes: each row says what its own pipe did.
import time
t = time.time()
item = lambda minutes: attention._item('pipe', ref('raw'), 'failing', error='x', retry=True, last_failure=ago(minutes))
ended = {attention.retry_key('pipe', ref('raw')): {
    'started': t - 60, 'done': t, 'success': True, 'ran': True, 'message': '', 'together': True}}
label = lambda minutes: attention.with_retries([item(minutes)], ended, lambda *_: True)[0]['label']
assert label(0) == 'Failed again' and label(30) is None
'''))


#: The Retry all button, as each viewer (or a browser that makes up the listed pipes) would use it.
RETRY_ALL = FAILING + '''
import dash
from dash._callback_context import context_value
from dash._utils import AttributeDict
from dash.exceptions import PreventUpdate
ran = []
def run_action(sysargs, username, metadata=None):
    ran.append([username, *sysargs])
    return {'success': True, 'msg': '', 'job': 'execute-1', 'stream': None}
execute.run_action = run_action
PROP = '{"kind":"all","name":"pipes","type":"overview-retry"}.n_clicks'
def ask(who, listed, prop=PROP, value=1, retries=None, together=None):
    ran.clear()
    context_value.set(AttributeDict(triggered_inputs=[{'prop_id': prop, 'value': value}]))
    buttons = [{'kind': 'pipe', 'name': name} for name in listed] + [{'kind': 'job', 'name': 'oa-job'}]
    try:
        return callbacks.retry_row([value], 0, buttons, retries, together, {'instance': I}, SESSIONS[who])
    except PreventUpdate:
        return None
short = lambda refs: sorted(name.split('|')[2] for name in refs)
'''


def test_retry_all_checks_every_pipe_on_the_server(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, RETRY_ALL + '''
out = {}
for who in SESSIONS:
    answer = ask(who, [hidden, shared, other, f'{I}|oa|missing|None', 'x'])
    if answer is None:
        out[who] = ['prevented', list(ran)]
        continue
    retries, disabled, started, alert = answer
    out[who] = {
        'ran': list(ran), 'following': not disabled, 'alert': dump(alert),
        'started': [] if started is dash.no_update else short(started.get('refs', [])),
        'rows': [] if retries is dash.no_update else sorted(retries),
    }
out['redrawn'] = [ask('admin', [shared, other], value=None), list(ran)]
print('JSON:' + json.dumps(out))
'''))
    admin = out['admin']
    assert admin['started'] == ['hidden_source', 'others', 'shared'] and admin['following']
    ### One job, of the pipes alone.
    assert len(admin['ran']) == 1 and admin['ran'][0][:3] == ['oa-admin', 'sync', 'pipes']
    assert 'oa-job' not in admin['ran'][0] and len(admin['rows']) == 3
    assert 'Syncing 3 pipes' in admin['alert'] and 'Synced' not in admin['alert']
    ### What a viewer may not change is refused by name, what they may not see is not mentioned.
    editor = out['editor']
    assert editor['started'] == ['shared'] and 'others' in editor['alert'] and '1 pipe refused' in editor['alert']
    assert 'hidden_source' not in json.dumps(editor) and 'missing' not in json.dumps(editor)
    assert 'hidden_source' in out['manager']['started']
    for who in ('viewer', 'nobody'):
        assert out[who]['ran'] == [] and out[who]['started'] == [] and not out[who]['following'], out[who]
        assert 'hidden_source' not in json.dumps(out[who]), who
    assert out['anonymous'] == ['prevented', []] and out['redrawn'] == [None, []]


def test_retry_all_says_how_many_pipes_failed(sandbox):
    """A job that synced some of its pipes counts as a success: the pipes' own records say the rest."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, RETRY_ALL + '''
from datetime import datetime, timezone
from meerschaum.api.dash import pipes_table
from meerschaum.api.dash.jobs import JobSnapshot
listed = {}
job_pages.get_job_snapshots = lambda **kwargs: dict(listed)
access.filter_jobs = lambda viewer, found: found
_, _, started, _ = ask('admin', [hidden, shared])
def ended(state, failing, who='admin', refs=None, left=0):
    listed.clear()
    if state:
        listed['execute-1'] = JobSnapshot({'name': 'execute-1', **state})
    at = datetime.now(timezone.utc).isoformat()
    pipes_table.get_sync_statuses = overview.get_sync_statuses = lambda instance, strict=False: {
        name: {'consecutive_failures': int(name in failing), 'success': name not in failing,
               'last_failure': at, 'last_success': at, 'message': 'x'} for name in (hidden, shared)}
    _, disabled, store, alert = ask(who, [], prop='overview-retry-interval.n_intervals',
                                    together={**started, 'refs': refs or started['refs'], 'left': left})
    return [disabled, None if alert is dash.no_update else dump(alert), None if store is dash.no_update else store.get('job')]
done = {'status': 'stopped', 'result': [True, 'x']}
print('JSON:' + json.dumps({
    'running': ended({'status': 'running'}, []), 'unwritten': ended({'status': 'stopped'}, []),
    'some': ended(done, [shared]), 'all_synced': ended(done, []), 'left': ended(done, [], left=3),
    'failed': ended({'status': 'stopped', 'result': [False, 'x']}, [hidden, shared]),
    ### Pipes the browser adds do not count for a viewer who may not see them.
    'forged': ended(done, [hidden], who='editor'),
}))
'''))
    for state in ('running', 'unwritten'):
        assert out[state][0] is False and 'Synced' not in str(out[state][1]), out[state]
    assert '1 of 2 pipes failed' in out['some'][1] and 'Synced' not in out['some'][1]
    assert out['some'][0] is True and out['some'][2] is None
    assert 'Synced 2 pipes' in out['all_synced'][1] and 'Left out' not in out['all_synced'][1]
    assert 'Left out: 3 pipes which waited on them' in out['left'][1]
    assert 'Synced' not in out['failed'][1] and out['failed'][0] is True
    assert 'of 2 pipes failed' not in out['forged'][1]
