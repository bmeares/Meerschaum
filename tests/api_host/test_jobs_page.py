"""The Jobs page: Jobs and Runs tabs, and a job's logs viewed in a modal."""
import json
from tests.api_host._helpers import AS_VIEWER, FAKE_VIEWERS, extract_json, run_python


def test_runs_is_a_tab_of_the_jobs_page(sandbox):
    root, plugins = sandbox
    result = run_python(root, plugins, '''
import json
from types import SimpleNamespace
from meerschaum.api.dash import dash_app
from meerschaum.api.dash.callbacks.dashboard import _paths, _pages
import meerschaum.api.dash.callbacks.jobs as cj
from meerschaum.api.dash import pages

def ids(component):
    found = []
    def walk(c):
        if isinstance(c, (list, tuple)):
            for x in c: walk(x)
            return
        cid = getattr(c, 'id', None)
        if cid is not None: found.append(cid)
        walk(getattr(c, 'children', None) or [])
    walk(component)
    return found

def find(component, cid):
    if isinstance(component, (list, tuple)):
        for c in component:
            found = find(c, cid)
            if found is not None: return found
        return None
    if getattr(component, 'id', None) == cid:
        return component
    children = getattr(component, 'children', None)
    return find(children, cid) if children is not None and not isinstance(children, str) else None

jobs_page = cj.render_job_page_from_url('/dash/jobs', {})
runs_page = cj.render_job_page_from_url('/dash/runs', {})
tabs = find(jobs_page, 'jobs-page-tabs')
runs_tabs = find(runs_page, 'jobs-page-tabs')

### Jobs and runs land in their own tab, both as the jobs table, from one listing.
from meerschaum.api.dash import jobs, job_views
jobs.get_job_snapshots = lambda: {
    'manual': SimpleNamespace(name='manual'),
    'execute-1': SimpleNamespace(name='execute-1'),
}
jobs.is_automatic_job = lambda job: job.name.startswith('execute-')
jobs.job_visible_to_session = lambda job, session: True
job_views.build_jobs_table = lambda jobs, **kw: [job.name for job in jobs]
print('JSON:' + json.dumps({
    'runs_path': _paths['/dash/runs'] is pages.jobs.layout,
    'nav': sorted(_pages),
    'tabs': [t.tab_id for t in tabs.children],
    'active': [tabs.active_tab, runs_tabs.active_tab],
    'content': 'jobs-page-tab-content' in ids(jobs_page),
    'modal': 'job-logs-modal' in ids(pages.jobs.layout) and 'job-logs-modal' in ids(pages.dashboard.layout),
    'jobs_tab': cj.build_jobs_tab(False, None),
    'runs_tab': cj.build_jobs_tab(True, None),
}))
''')
    assert result.returncode == 0, result.stderr
    out = json.loads(result.stdout.split('JSON:')[-1])
    assert out['runs_path']
    assert 'Jobs' in out['nav'] and 'Runs' not in out['nav']
    assert out['tabs'] == ['jobs', 'runs']
    assert out['active'] == ['jobs', 'runs']
    assert out['content'] and out['modal']
    assert out['jobs_tab'] == ['manual']
    assert out['runs_tab'] == ['execute-1']


def test_logs_menu_views_and_downloads(sandbox):
    root, plugins = sandbox
    result = run_python(root, plugins, '''
import json
from meerschaum.api.dash import dash_app
from meerschaum.jobs import Job
from meerschaum.api.dash.job_views import build_job_card

job = Job('w5logs', 'show version', executor_keys='local')
card = build_job_card(job, authenticated=True)
items = []
def walk(c):
    if isinstance(c, (list, tuple)):
        for x in c: walk(x)
        return
    if type(c).__name__ == 'DropdownMenuItem': items.append(c.children)
    walk(getattr(c, 'children', None) or [])
walk(card)
print('JSON:' + json.dumps(items))
''')
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout.split('JSON:')[-1]) == ['View', 'Follow logs', 'Download']


def test_logs_modal_follows_a_running_job_and_sends_only_changes(sandbox):
    root, plugins = sandbox
    result = run_python(root, plugins, AS_VIEWER + '''
import json
from dash import no_update
from dash.exceptions import PreventUpdate
from meerschaum.api.dash import dash_app
import meerschaum.api.dash.callbacks.job_logs as cj

state = {'text': '\\x1b[32mline 1\\x1b[0m\\n', 'status': 'running'}
as_viewer()
cj.read_job_logs = lambda name, session: {'job': name, **state, 'digest': cj._digest(state['text'])}
session = {'session-id': 'abc'}
out = {}

opened = cj.job_logs_outputs({'type': 'job-view-logs-button', 'index': 'w5'}, 1, False, None, session)
out['open'] = [opened[0], sorted(opened[2]), opened[3]['text'], opened[4]]

### A card appearing (no click) opens nothing.
try:
    cj.job_logs_outputs({'type': 'job-view-logs-button', 'index': 'w5'}, None, False, None, session)
    out['appear'] = 'updated'
except PreventUpdate:
    out['appear'] = 'prevented'

### Nothing new: no update.
try:
    cj.job_logs_outputs('job-logs-interval', 3, True, opened[2], session)
    out['same'] = 'updated'
except PreventUpdate:
    out['same'] = 'prevented'

state['text'] += 'line 2\\n'
grown = cj.job_logs_outputs('job-logs-interval', 4, True, opened[2], session)
out['grown'] = [grown[1] is no_update, grown[3]['text'], grown[4]]

state['status'] = 'stopped'
stopped = cj.job_logs_outputs('job-logs-interval', 5, True, grown[2], session)
out['stopped'] = [stopped[1] is no_update, stopped[3] is no_update, stopped[4]]

closed = cj.job_logs_outputs('job-logs-modal', None, False, stopped[2], session)
out['closed'] = [closed[2], closed[3], closed[4]]
print('JSON:' + json.dumps(out))
''')
    assert result.returncode == 0, result.stderr
    out = json.loads(result.stdout.split('JSON:')[-1])
    assert out['open'] == [True, ['digest', 'job', 'status'],
                           '\x1b[32mline 1\x1b[0m\n', False]
    assert out['appear'] == 'prevented'
    assert out['same'] == 'prevented'
    assert out['grown'] == [True, '\x1b[32mline 1\x1b[0m\nline 2\n', False]
    assert out['stopped'] == [False, True, True]
    assert out['closed'] == [None, None, True]


def test_a_jobs_logs_and_errors_need_logs_read(sandbox):
    """
    A job's page has its logs, and a failing job its error line, only for a viewer with
    `logs:read`; the page's refresh sends only what changed, and nothing to anyone else.
    """
    root, plugins = sandbox
    result = run_python(root, plugins, FAKE_VIEWERS + '''
import json
from types import SimpleNamespace
from dash.exceptions import PreventUpdate
from meerschaum.api.dash import dash_app
import meerschaum.api.dash._support as support
import meerschaum.api.dash.callbacks.jobs as cj
import meerschaum.api.dash.jobs as jm

state = {'text': 'laps\\n  Could not reach the database.\\n', 'status': 'stopped'}
def get_job(name, sysargs=None):
    return SimpleNamespace(
        name=name, sysargs=['sync', 'pipes'], label='sync pipes', status=state['status'],
        began=None, paused=None, ended=None, stop_time=None, health=None,
        result=(False, '(0 succeeded, 1 failed).'), exists=lambda: name == 'nightly',
        get_logs=lambda: state['text'], get_daemon_properties=lambda: {},
    )
from meerschaum.api.dash import job_views
from meerschaum.api.dash.callbacks import job_logs
support.get_job = get_job
jm.jobs_route_group_allowed = lambda: True
jm.job_visible_to_session = lambda job, session: True
fake_viewers({
    'reader': {'permissions': ['jobs:read', 'jobs:execute', 'logs:read']},
    'blind': {'permissions': ['jobs:read']},
})

def session(who): return {'session-id': who}
def refresh(who, meta):
    try:
        return [x if isinstance(x, (dict, int)) else 'no_update'
                for x in job_logs.refresh_job_page_logs(1, meta, session(who))]
    except PreventUpdate:
        return 'prevented'

out = {}
for who in ('reader', 'blind'):
    page = str(cj.render_job_page_from_url('/dash/jobs/nightly', session(who)))
    out[who] = {
        'logs': 'job-page-logs-view' in page,
        'text': 'Could not reach' in page,
        'start': "'action': 'start'" in page,
        'delete': "'job-delete-button'" in page and 'DropdownMenuItem' in page,
    }
    rights = jm.job_rights(jm._viewer_of(who))
    out[who]['row'] = 'Could not reach the database.' in str(
        job_views.build_job_row(get_job('nightly'), authenticated=True, rights=rights))
missing = str(cj.render_job_page_from_url('/dash/jobs/nope', session('reader')))
out['missing'] = 'Job not found' in missing
meta = {'job': 'nightly', 'status': 'stopped', 'digest': job_logs._digest(state['text'])}
out['same'] = refresh('reader', meta)
state.update(text=state['text'] + 'more\\n', status='running')
out['grown'] = refresh('reader', meta)
out['refused'] = refresh('blind', meta)
out['anonymous'] = refresh('nobody', meta)
print('JSON:' + json.dumps(out))
''')
    out = extract_json(result)
    assert out['reader'] == {'logs': True, 'text': True, 'start': True, 'delete': False, 'row': True}
    assert out['blind'] == {'logs': False, 'text': False, 'start': False, 'delete': False, 'row': False}
    assert out['missing']
    assert out['same'] == ['no_update', 'no_update', 6000]
    assert out['grown'][0]['status'] == 'running' and out['grown'][1]['text'].endswith('more\n')
    assert out['grown'][2] == 1500
    assert out['refused'] == out['anonymous'] == 'prevented'


def test_the_error_line_of_a_jobs_output(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash.job_logs import error_line
stamp = '2026-10-27 11:58 | '
log = '\\n'.join(stamp + line for line in [
    ' ❌ Error while syncing \\x1b[1;37mPipe(\\x1b[0m\\'a\\', \\'b\\'):',
    '    Could not stage new data from its SQL query definition.',
    '  Could not stage new data from its        ',
    '  SQL query definition.                    ',
    ' 💢 It took 1.3 seconds to sync 1 pipe',
    '    (0 succeeded, 1 failed).',
    '',
])
print('JSON:' + json.dumps({
    'log': error_line(log),
    'colon': error_line('Failed to fetch data from sql:shop:\\n    the file is locked\\n'),
    'summary': error_line('It took 1 second.\\n(0 succeeded, 1 failed).'),
    'fine': error_line('Synced 3 pipes.'),
    'twice': error_line("Pipe('a', 'b', instance='sql:x'): Failed to sync Pipe('a', 'b')."),
    'once': error_line("Pipe('a', 'b'): Failed to sync Pipe('a', 'bc')."),
    'none': error_line(None),
}))
'''))
    assert out['log'] == 'Could not stage new data from its SQL query definition.'
    assert out['colon'] == 'Failed to fetch data from sql:shop: the file is locked'
    assert out['summary'] == out['fine'] == out['none'] == ''
    ### A pipe is named once.
    assert out['twice'] == "Failed to sync Pipe('a', 'b')."
    assert out['once'] == "Pipe('a', 'b'): Failed to sync Pipe('a', 'bc')."


def test_the_new_job_form_shows_a_schedules_next_runs(sandbox):
    """The Schedule field takes what `-s` takes, and shows its next three runs or its problem."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from datetime import datetime, timezone
from meerschaum.api.dash.job_form import build_new_job_sysargs, schedule_summary
now = datetime(2026, 10, 27, 11, 58, tzinfo=timezone.utc)
def shown(schedule):
    summary = schedule_summary(schedule, now=now)
    if not summary: return []
    children = summary.children
    return [item.children for item in children] if isinstance(children, list) else children
print('JSON:' + json.dumps({
    'interval': shown('every 2 hours starting 2026-10-27 10:00'),
    'now': shown('every 10 minutes')[0],
    'cron': shown('0 6 * * 1'),
    'zone': shown('daily and mon-fri starting 09:00 tz America/New_York'),
    'never': shown('jan & feb'),
    'jitter': len(shown('daily and mon-fri starting 09:00 tz America/New_York jitter 30')),
    'bad': shown('every 10 lightyears'),
    'empty': shown(' '),
    'form': [build_new_job_sysargs(action='show version', repeat='schedule', schedule=s, omitted=frozenset())[0]
             for s in ('0 6 * * 1', 'every 10 lightyears')],
}))
'''))
    assert out['interval'] == ['Tue 27 Oct 12:00 UTC', 'Tue 27 Oct 14:00 UTC', 'Tue 27 Oct 16:00 UTC']
    assert out['now'] == 'Now'
    assert out['cron'] == ['Mon 02 Nov 06:00 UTC', 'Mon 09 Nov 06:00 UTC', 'Mon 16 Nov 06:00 UTC']
    assert out['zone'][0] == 'Tue 27 Oct 09:00 UTC-0400' and out['zone'][-1] == 'Thu 29 Oct 09:00 UTC-0400'
    assert out['never'] == 'No next run'
    assert out['jitter'] == 3
    assert out['bad'].startswith("Invalid interval 'lightyears'")
    assert out['empty'] == []
    assert out['form'] == [['show', 'version', '-s', '0 6 * * 1'], None]
