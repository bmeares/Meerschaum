"""
The console's Jobs, Users, Plugins and Tokens pages: the New job form's command, job
health in the one-word Status and the Last Run column, the grouped jobs table, the users' admin actions with the last-admin
guard, the Installed plugins listing and the New token button. In process (host mode), with a
temporary root, plugins directory and SQLite instance; the browser flows are in
`tests/console/test_jobs_users_plugins_tokens_pages.py`.
"""

import json
import pathlib
import shutil
import tempfile

import pytest

from tests.api_host._helpers import FAKE_VIEWERS, AS_VIEWER, run_python, extract_json


@pytest.fixture
def own_sandbox(api_host_deps_ready):
    """A fresh root for a test that registers users, so other tests' user listings stay exact."""
    scratch = pathlib.Path.home() / '.cache' / 'mrsm-api-host-tests'
    scratch.mkdir(parents=True, exist_ok=True)
    root = pathlib.Path(tempfile.mkdtemp(prefix='mrsm-apihost-', dir=scratch))
    plugins = pathlib.Path(tempfile.mkdtemp(prefix='mrsm-apihost-plugins-', dir=scratch))
    try:
        yield root, plugins
    finally:
        shutil.rmtree(root, ignore_errors=True)
        shutil.rmtree(plugins, ignore_errors=True)


def test_new_job_form_builds_the_start_job_command(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash.job_form import (
    build_new_job_sysargs, job_command_preview, validate_new_job_name, job_action_options,
    action_selects_pipes, action_selects_pipeline,
)
omitted = frozenset({'sh', 'os', 'api'})
b = lambda **kw: build_new_job_sysargs(omitted=omitted, instance='sql:main', **kw)
out = {
    'default_needs_schedule': b(action='sync pipes', repeat='schedule'),
    'schedule': b(action='sync pipes', connector_keys=['sql:a'], metric_keys=['m1', 'm2'],
                  location_keys=[None], tags=['t'], repeat='schedule', schedule='every 10 minutes'),
    'bad_schedule': b(action='sync pipes', repeat='schedule', schedule='every 10 lightyears')[1] != '',
    'loop': b(action='sync pipes', repeat='loop', min_seconds='30'),
    'once_restart': b(action='show version', repeat='once', restart=True),
    'pipeline': b(action='sync pipelines', pipeline='daily', repeat='loop'),
    'pipeline_missing': b(action='sync pipelines', repeat='once'),
    'arguments': b(action='verify pipes', arguments='--workers 4 -i sql:other', repeat='once'),
    'owned_flag': b(action='sync pipes', arguments='-d', repeat='once'),
    'owned_name': b(action='sync pipes', arguments='--name x', repeat='once'),
    'omitted': b(action='sh ls', repeat='once'),
    'negative': b(action='sync pipes', repeat='loop', min_seconds=-1),
    'preview': job_command_preview(['sync', 'pipes', '-s', 'every 10 minutes'], 'my-job'),
    'names': [validate_new_job_name(n, existing=['taken'])[0] for n in ('ok-name', '', 'bad name', 'a;b', 'taken')],
    'selects': [action_selects_pipes('sync pipes'), action_selects_pipes('show version'),
                action_selects_pipeline('sync pipelines'), action_selects_pipeline('sync pipes')],
}
options = job_action_options(omitted=omitted)
out['first_option'] = options[0]['value']
out['options'] = [o['value'] for o in options]
print('JSON:' + json.dumps(out))
'''))
    assert out['default_needs_schedule'][0] is None
    assert 'schedule' in out['default_needs_schedule'][1]
    assert out['schedule'] == [[
        'sync', 'pipes', '-c', 'sql:a', '-m', 'm1', 'm2', '-l', 'None', '-t', 't',
        '-i', 'sql:main', '-s', 'every 10 minutes',
    ], '']
    assert out['bad_schedule']
    assert out['loop'] == [['sync', 'pipes', '-i', 'sql:main', '--loop', '--min-seconds', '30'], '']
    assert out['once_restart'] == [['show', 'version', '--restart'], '']
    assert out['pipeline'] == [['sync', 'pipelines', 'daily', '-i', 'sql:main', '--loop'], '']
    assert out['pipeline_missing'][0] is None
    ### The arguments name another instance: the console's is not added.
    assert out['arguments'] == [['verify', 'pipes', '--workers', '4', '-i', 'sql:other'], '']
    assert out['owned_flag'][0] is None and '-d' in out['owned_flag'][1]
    assert out['owned_name'][0] is None
    assert out['omitted'][0] is None
    assert out['negative'][0] is None
    assert out['preview'] == "mrsm sync pipes -s 'every 10 minutes' --name my-job -d"
    assert out['names'] == [True, False, False, False, False]
    assert out['selects'] == [True, False, True, False]
    assert out['first_option'] == 'sync pipes'
    assert 'sync pipelines' in out['options'] and 'show version' in out['options']
    assert not any(option.split()[0] in ('sh', 'os', 'api') for option in out['options'])


def test_new_job_form_lists_the_instances_pipes(sandbox):
    """
    The New job form's Connectors, Metrics, Locations and Tags list the instance's pipes (SQL
    instances answer `(ck, mk, lk, parameters)`), a pick is in the command, and a failure to read
    the pipes is shown in the form rather than leaving it empty.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, AS_VIEWER + '''
import json, shlex
from types import SimpleNamespace
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import dash_app
from meerschaum.core.Pipeline._saved import save_pipeline
import meerschaum.api.dash.callbacks.new_job as cj
from meerschaum.api.dash.job_form import pipes_keys_options

conn = get_api_connector()
for keys, tags in (
    (('c-demo:sales', 'store_00', None), ['retail']),
    (('c-demo:odd', "o'brien metric", 'loc/with slash'), []),
    (('c-demo:weather', 'temp', 'atl'), ['weather', 'daily']),
):
    assert mrsm.Pipe(*keys, instance=conn, tags=tags).register()[0]
### A saved Pipeline (its registry pipe is an internal `mrsm` pipe, never an option).
save_pipeline('c-line', ['sql:apihosttest|c-demo:sales|store_00|None'], 'sql:apihosttest')

as_viewer()
cj._new_job_instance = lambda: conn
cj.dash = SimpleNamespace(callback_context=SimpleNamespace(triggered_id='jobs-new-button'))
session = {'session-id': 'sid'}
opened = cj.toggle_new_job_modal(1, None, session)

def preview(**kw):
    fields = dict(
        action='sync pipes', connector_keys=[], metric_keys=[], location_keys=[], tags=[],
        pipeline=None, arguments='', repeat='once', schedule='', min_seconds=None, restart=False,
        name='c-job',
    )
    fields.update(kw)
    return cj.preview_new_job(*fields.values(), session)

previews = [
    preview(connector_keys=['c-demo:sales']),
    preview(metric_keys=["o'brien metric"], location_keys=['None'], tags=['retail']),
    preview(action='sync pipelines', pipeline='c-line'),
]
### The command shows while the schedule or the name is missing or wrong; the job cannot be created.
unready = [[shown[0], 'invalid' in shown[1], shown[2], shown[-1]] for shown in (
    preview(repeat='schedule'), preview(repeat='schedule', schedule='every 10 lightyears'),
    preview(name='two words'), preview(arguments='--name x'),
)]

class Down:
    def __str__(self):
        return 'sql:down'
    def fetch_pipes_keys(self, **kwargs):
        raise RuntimeError('database is down')

class Plain:
    """An instance whose keys come without parameters (a 3-tuple `fetch_pipes_keys()`)."""
    def __str__(self):
        return 'example:plain'
    def fetch_pipes_keys(self, **kwargs):
        return [('a', 'b', 'None'), ('c', 'd', 'e')]

cj._new_job_instance = lambda: Down()
failed = cj.toggle_new_job_modal(1, None, session)
cj._new_job_instance = lambda: Plain()
plain = cj.toggle_new_job_modal(1, None, session)

print('JSON:' + json.dumps({
    'alert': opened[4],
    'connectors': opened[5],
    'metrics': opened[6],
    'locations': opened[7],
    'tags': opened[8],
    'pipelines': opened[9],
    'previews': [shown[0] for shown in previews],
    'unready': unready,
    'quoted_metric': shlex.quote("o'brien metric"),
    'failed_alert': str(failed[4]),
    'failed_connectors': failed[5],
    'plain': [plain[5], plain[8], plain[4]],
    'raw': [
        pipes_keys_options([('a', 'b', 'None'), ('mrsm', 'pipeline', 'x')]),
        pipes_keys_options({
            1: ('a', 'b', None, '{"tags": ["t1"]}'),
            2: ('c', 'd', 'e', ['t2', None]),
            3: ('f', 'g', 'h', {'tags': 'solo'}),
            4: ('mrsm', 'pipeline', 'p', {'tags': ['internal']}),
        }),
    ],
}))
'''))
    assert out['alert'] == []
    assert out['connectors'] == ['c-demo:odd', 'c-demo:sales', 'c-demo:weather']
    assert out['metrics'] == ["o'brien metric", 'store_00', 'temp']
    assert out['locations'] == ['atl', 'loc/with slash', 'None']
    assert out['tags'] == ['daily', 'retail', 'weather']
    assert out['pipelines'] == ['c-line']
    assert out['previews'][0] == 'mrsm sync pipes -c c-demo:sales -i sql:apihosttest --name c-job -d'
    assert out['previews'][1] == (
        f"mrsm sync pipes -m {out['quoted_metric']} -l None -t retail -i sql:apihosttest --name c-job -d"
    )
    assert out['previews'][2] == 'mrsm sync pipelines c-line -i sql:apihosttest --name c-job -d'
    command = 'mrsm sync pipes -i sql:apihosttest '
    assert out['unready'] == [
        [command + "-s '…' --name c-job -d", False, True, ''],
        [command + "-s 'every 10 lightyears' --name c-job -d", False, True, ''],
        [command + "--name 'two words' -d", False, True, 'Job names cannot contain spaces or slashes.'],
        ["Remove '--name' from the arguments: the form sets it.", True, True, ''],
    ]
    assert 'database is down' in out['failed_alert'] and 'sql:down' in out['failed_alert']
    assert out['failed_connectors'] == []
    ### Without parameters in the keys, each pipe's parameters are read (its access decides
    ### who sees its keys; its tags come along): these pipes cannot be read, so they have none.
    assert out['plain'] == [['a', 'c'], [], []]
    assert out['raw'][0] == [
        {'connector_keys': ['a'], 'metric_keys': ['b'], 'location_keys': ['None'], 'tags': []}, False,
    ]
    assert out['raw'][1][0]['connector_keys'] == ['a', 'c', 'f']
    assert out['raw'][1][0]['location_keys'] == ['e', 'h', 'None']
    assert out['raw'][1][0]['tags'] == ['solo', 't1', 't2'] and out['raw'][1][1] is True


def test_job_status_is_one_word_and_last_run_its_own_column(sandbox):
    """
    A job's Status is one word (its health picks it: Stalled, Failing, Failed), and when it last
    ran is the Last Run column's (`job_last_run`), with the exact times in its title.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from meerschaum.api.dash.jobs import job_status_summary, job_last_run, time_ago

now = datetime(2026, 10, 27, 12, 0, tzinfo=timezone.utc)
ago = lambda **kw: (now - timedelta(**kw)).isoformat()
naive_ago = lambda **kw: (now - timedelta(**kw)).replace(tzinfo=None)
def job(status, sysargs=('sync', 'pipes'), result=(True, 'ok'), stop_time=None, began=None, ended=None):
    return SimpleNamespace(status=status, sysargs=list(sysargs), result=result, stop_time=stop_time,
                           began=began, ended=ended)
health = lambda state, **kw: {'state': state, 'consecutive_failures': kw.pop('failures', 0), **kw}
out = {
    'healthy': job_status_summary(job('running'), health('healthy', last_success=ago(minutes=2))),
    'stalled': job_status_summary(job('running'), health('stalled', last_success=ago(hours=3))),
    'stalled_never': job_status_summary(job('running'), health('stalled')),
    'failing': job_status_summary(job('running'), health('failing', failures=4, last_success=ago(days=2))),
    'no_health': job_status_summary(job('running'), {}),
    'paused': job_status_summary(job('paused'), health('healthy', last_success=ago(minutes=30))),
    'stopped': job_status_summary(job('stopped'), health('stopped', last_success=ago(days=1))),
    'stopped_failed': job_status_summary(job('stopped', result=(False, 'boom')), {}),
    ### The health of a stopped one-shot job says `stopped` with no failed laps: its result counts.
    'stopped_failed_health': job_status_summary(
        job('stopped', ('show', 'pipes'), result=(False, 'boom')), health('stopped'),
    ),
    'stopped_by_hand': job_status_summary(job('stopped', result=(False, 'x'), stop_time=now), {}),
    'missing': job_status_summary(None),
    ### Last Run: the last lap of a job that repeats, else the run's end (or its start while it
    ### runs); the title has the exact times and the failures.
    'last_lap': job_last_run(job('running', began=naive_ago(days=3)),
                             health('healthy', last_lap=ago(minutes=2), last_success=ago(minutes=2)), now=now),
    'last_lap_failing': job_last_run(
        job('running'), health('failing', failures=4, last_lap=ago(minutes=1), last_success=ago(days=2)), now=now,
    ),
    'first_lap': job_last_run(job('running', began=naive_ago(minutes=5)), {}, now=now),
    'one_shot': job_last_run(job('stopped', ('show', 'version'), began=naive_ago(hours=5, minutes=1),
                                 ended=naive_ago(hours=5)), {}, now=now),
    'never': job_last_run(job('stopped'), {}, now=now),
    'ago': [time_ago(ago(seconds=10), now), time_ago(ago(minutes=59), now), time_ago(ago(hours=5), now),
            time_ago(ago(days=1, hours=2), now), time_ago(ago(days=12), now), time_ago(None, now),
            time_ago('2026-10-27T11:58:00', now)],
}
print('JSON:' + json.dumps(out))
'''))
    assert out['healthy'] == ['running', 'Running']
    assert out['stalled'] == ['stalled', 'Stalled']
    assert out['stalled_never'] == ['stalled', 'Stalled']
    assert out['failing'] == ['failing', 'Failing']
    assert out['no_health'] == ['running', 'Running']
    assert out['paused'] == ['paused', 'Paused']
    assert out['stopped'] == ['stopped', 'Stopped']
    assert out['stopped_failed'] == ['failed', 'Failed']
    assert out['stopped_failed_health'] == ['failed', 'Failed']
    assert out['stopped_by_hand'] == ['stopped', 'Stopped']
    assert out['missing'] == ['dne', 'Missing']
    assert out['last_lap'] == ['2 min ago', 'Last sync ended 2026-10-27 11:58 UTC']
    assert out['last_lap_failing'][0] == '1 min ago'
    assert out['last_lap_failing'][1].split('\n') == [
        'Last sync ended 2026-10-27 11:59 UTC', '4 failed syncs in a row', 'Last good sync 2026-10-25 12:00 UTC',
    ]
    assert out['first_lap'] == ['5 min ago', 'Last sync began 2026-10-27 11:55 UTC']
    assert out['one_shot'] == ['5 h ago', 'Last run ended 2026-10-27 07:00 UTC']
    assert out['never'] == ['Never', '']
    assert out['ago'] == ['just now', '59 min ago', '5 h ago', '1 day ago', '12 days ago', '', '2 min ago']


def test_job_status_dot_follows_the_health_state(sandbox):
    """
    The state of a job's page and card: its color (`ui.status`) follows the job's state, so a
    running job that fails or stalls does not look like a healthy one, and its text is the
    state's one word.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from types import SimpleNamespace
from meerschaum.api.dash.job_views import build_status_children

def line(status, health=None, result=(True, 'ok')):
    job = SimpleNamespace(status=status, sysargs=['sync', 'pipes'], health=health, result=result,
                          stop_time=None)
    status = build_status_children(job)
    return [status.children, status.className.split()]

print('JSON:' + json.dumps({
    'running': line('running', {'state': 'healthy', 'consecutive_failures': 0}),
    'failing': line('running', {'state': 'failing', 'consecutive_failures': 20}),
    'stalled': line('running', {'state': 'stalled'}),
    'paused': line('paused', {'state': 'healthy'}),
    'stopped': line('stopped', {}),
    'failed': line('stopped', {}, result=(False, 'boom')),
}))
'''))
    kinds = {
        'running': ('Running', 'run'), 'failing': ('Failing', 'bad'), 'stalled': ('Stalled', 'warn'),
        'paused': ('Paused', 'paused'), 'stopped': ('Stopped', 'idle'), 'failed': ('Failed', 'bad'),
    }
    for state, (word, kind) in kinds.items():
        assert out[state] == [word, ['mrsm-status', f'mrsm-status-{kind}', f'job-state-{state}']]


def test_new_job_and_job_buttons_start_jobs_through_the_server(sandbox):
    """
    New job and the job buttons never start a job in the API host: the Main API admits and
    starts it as the session's user (`POST /jobs/{name}`, `POST /jobs/{name}/start|stop`), and
    its refusal is the console's answer.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, FAKE_VIEWERS + '''
import json
import meerschaum.api.dash.callbacks.new_job as cj
from meerschaum.api.host._server_client import InMemoryTransport, use_transport

from meerschaum.api.dash import jobs
from meerschaum.api.dash.callbacks import job_controls
jobs.jobs_route_group_allowed = lambda: True
fake_viewers({
    'admin': {'admin': True},
    'bob': {'role': 'operator'},
    'ed': {'role': 'editor'},
})

def server(request):
    if request.method == 'POST' and request.path == '/jobs/c-other':
        return (200, [False, 'The server refused this command: not for you.'])
    if request.method == 'POST' and request.path == '/jobs/c-sandboxed':
        return (500, {'success': False, 'message': (
            'A sandbox probe needs the registered native mrsm host; Python embedding cannot '
            'establish pre-startup confinement.')})
    return (200, [True, 'Started.'])

transport = InMemoryTransport(handler=server)
out = {}
with use_transport(transport):
    out['created'] = cj.create_job_from_form(['show', 'version'], 'c-console-job', 'admin')
    out['invalid_name'] = cj.create_job_from_form(['show', 'version'], 'bad name', 'admin')
    out['non_admin'] = cj.create_job_from_form(['show', 'version'], 'c-other', 'bob')
    out['launcher'] = cj.create_job_from_form(['show', 'version'], 'c-sandboxed', 'bob')
    out['editor'] = cj.create_job_from_form(['show', 'version'], 'c-editor', 'ed')
    out['refused'] = cj.create_job_from_form(['show', 'version'], 'c-third', 'nobody')
    class Stopped:
        name = 'c-console-job'
        status = 'stopped'
    out['start'] = job_controls.manage_job(Stopped(), 'start', 'admin')
    out['restart'] = job_controls.manage_job(Stopped(), 'restart', 'admin')
out['requests'] = [
    [r.method, r.path, (r.json() if r.body else None)] for r in transport.requests
]
print('JSON:' + json.dumps(out))
'''))
    assert out['created'] == [True, "Created job 'c-console-job'."], out['created']
    assert not out['invalid_name'][0]
    assert out['non_admin'] == [False, 'The server refused this command: not for you.']
    ### An internal launcher error is never the whole answer.
    assert not out['launcher'][0] and "sandbox" in out['launcher'][1]
    assert out['launcher'][1].startswith('The server could not start this job')
    assert not out['editor'][0] and 'not allowed' in out['editor'][1]
    assert not out['refused'][0]
    assert out['start'] == [True, 'Started.']
    assert out['restart'][0], out['restart']
    assert out['requests'] == [
        ['POST', '/jobs/c-console-job', {'sysargs': ['show', 'version'], 'properties': {}}],
        ['POST', '/jobs/c-other', {'sysargs': ['show', 'version'], 'properties': {}}],
        ['POST', '/jobs/c-sandboxed', {'sysargs': ['show', 'version'], 'properties': {}}],
        ['POST', '/jobs/c-console-job/start', None],
        ['POST', '/jobs/c-console-job/start', None],
    ]


def test_scheduling_a_pipeline_starts_its_job_through_the_server(own_sandbox):
    """
    Scheduling a Pipeline from the console never creates or starts its job in the API host: the
    Main API admits and starts it (`POST /jobs/{name}`) on the session user's identity.
    """
    root, plugins = own_sandbox
    out = extract_json(run_python(root, plugins, FAKE_VIEWERS + '''
import json
from types import SimpleNamespace
import dash
import jwt
import meerschaum.jobs as jobs
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash.callbacks import pipeline_management as page
from meerschaum.api.host._server_client import InMemoryTransport, use_transport

def local_start(*args, **kwargs):
    raise AssertionError('the console started a job locally')

jobs.Job.start = local_start
jobs.get_jobs = lambda *args, **kwargs: {}
from meerschaum.api.dash import pipeline_access
pipeline_access.require_session = lambda _: None
pipeline_access.require_members_rights = lambda *args: None
page.instances.get_instance = lambda *args, **kwargs: 'sql:apihosttest'
page.access.visible_pipeline = lambda *args, **kwargs: True
page.list_pipelines = lambda *args: {'daily': {'name': 'daily', 'revision': 1}}
from meerschaum.api import get_api_connector
from tests.quick_users import User
conn = get_api_connector()
assert conn.register_user(User('c-sched-alice', 'correct-horse-7', instance=conn))[0]
fake_viewers({'c-sched-alice': {'role': 'operator'}})
dash.ctx = SimpleNamespace(triggered_id='pipeline-job-create')
transport = InMemoryTransport(handler=lambda request: (200, [True, 'Started.']))
with use_transport(transport):
    children = page.manage_jobs(
        'daily', 0, 1, [], [], 'c-daily-schedule', 'every 1 hour', 2, 1, [],
        '?instance=sql%3Aapihosttest', {'session-id': 'c-sched-alice'},
    )
request = transport.requests[0]
token = request.headers['authorization'].split(' ', 1)[1]
print('JSON:' + json.dumps({
    'requests': [[r.method, r.path] for r in transport.requests],
    'sysargs': request.json()['sysargs'],
    'properties': request.json()['properties'],
    'subject': jwt.decode(token, options={'verify_signature': False})['sub'],
    'answer': str(children[0]),
}))
'''))
    assert out['requests'] == [['POST', '/jobs/c-daily-schedule']]
    assert out['sysargs'][:5] == ['sync', 'pipeline', 'daily', '-i', 'sql:apihosttest'], out
    assert 'every 1 hour' in out['sysargs'], out['sysargs']
    assert out['properties'] == {}
    assert out['subject'] == 'c-sched-alice'
    assert 'Started.' in out['answer'], out['answer']


def test_jobs_tab_is_a_grouped_table_with_a_filter(sandbox):
    """
    The Jobs tab is always the jobs table: a group per state (Running, Paused, Stopped, in that
    order; an empty one hidden), the rows by name with their Status, Last Run and command; the
    filter box past eight jobs; `?status=` the jobs in one state.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, AS_VIEWER + '''
import json
from types import SimpleNamespace
from meerschaum.api.dash import dash_app
import meerschaum.api.dash.callbacks.jobs as cj

def walk(component, found):
    if isinstance(component, (list, tuple)):
        for x in component: walk(x, found)
        return found
    if component is None or isinstance(component, (str, int, float)):
        return found
    found.append(component)
    walk(getattr(component, 'children', None), found)
    return found

def ids(component):
    return [c.id for c in walk(component, []) if getattr(c, 'id', None) is not None]

def rows(component):
    out = []
    for c in walk(component, []):
        cid = getattr(c, 'id', None)
        if isinstance(cid, dict) and cid.get('type') == 'job-row':
            cells = c.children
            out.append([cid['index'], c.className, cells[1].children.children, cells[4].children.children])
    return out

def fake(name, status='stopped'):
    return SimpleNamespace(name=name, sysargs=['sync', 'pipes', '-m', name], status=status,
                           label='sync pipes -m ' + name, began=None, paused=None, ended=None,
                           result=(True, 'ok'), stop_time=None, health=None)

jobs = {}
cj._listed_jobs = lambda is_runs, session_id: dict(jobs)
as_viewer()
import meerschaum.api.dash.jobs as jm
jm.is_automatic_job = lambda job: False

jobs.update({'b-stopped': fake('b-stopped'), 'a-running': fake('a-running', 'running'),
             'c-paused': fake('c-paused', 'paused')})
few, few_names, few_total = cj.build_jobs_tab(False, 'sid', with_total=True)
groups = [(c.id['index'], c.className) for c in walk(few, []) if isinstance(getattr(c, 'id', None), dict)
          and c.id.get('type') == 'jobs-group']
jobs.update({f'job-{i}': fake(f'job-{i}') for i in range(3, 12)})
many, many_names, many_total = cj.build_jobs_tab(False, 'sid', with_total=True)
filtered, filtered_names, _ = cj.build_jobs_tab(False, 'sid', filter_text='job-1', with_total=True)
### `?status=` (the Overview's Jobs tile): the jobs in one state.
jobs['job-3'].result = (False, 'boom')
stopped, stopped_names, _ = cj.build_jobs_tab(False, 'sid', status='stopped', with_total=True)
failing, failing_names, _ = cj.build_jobs_tab(False, 'sid', status='failing', with_total=True)
paused_only = cj.build_jobs_tab(False, 'sid', status='paused')
stalled = cj.build_jobs_tab(False, 'sid', status='stalled')
empty_groups = [(c.id['index'], c.className) for c in walk(paused_only, []) if isinstance(getattr(c, 'id', None), dict)
                and c.id.get('type') == 'jobs-group']
jobs.clear()
empty = cj.build_jobs_tab(False, 'sid')
### The filter box: past eight jobs, or when filtering.
filter_hidden = []
for n in (3, 9):
    jobs.clear(); jobs.update({f'job-{i}': fake(f'job-{i}') for i in range(n)})
    filter_hidden.append(cj.render_jobs_page_tab('jobs', None, 0, None, {'session-id': 'sid'})[2])
print('JSON:' + json.dumps({
    'few_table': 'jobs-table' in ids(few),
    'few_rows': rows(few),
    'groups': groups,
    'totals': [few_total, many_total],
    'many_rows': len(rows(many)),
    'filtered': filtered_names,
    'row_menu': [i['action'] for i in ids(many) if isinstance(i, dict) and i.get('type') == 'job-row-action'][:3],
    'empty_text': str(empty),
    'stopped': len(stopped_names),
    'failing': failing_names,
    'failing_rows': [row[:3] for row in rows(failing)],
    'stalled': str(stalled),
    'empty_groups': empty_groups,
    'filter_hidden': filter_hidden,
}))
'''))
    assert out['few_table']
    ### Rows by name; the group is each row's class (`jobs.css` orders the groups).
    assert out['few_rows'] == [
        ['a-running', 'job-row job-group-running', 'Running', 'sync pipes -m a-running'],
        ['b-stopped', 'job-row job-group-stopped', 'Stopped', 'sync pipes -m b-stopped'],
        ['c-paused', 'job-row job-group-paused', 'Paused', 'sync pipes -m c-paused'],
    ]
    assert out['groups'] == [
        ['failed', 'jobs-group-row jobs-group-failed jobs-group-empty'],
        ['running', 'jobs-group-row jobs-group-running'],
        ['paused', 'jobs-group-row jobs-group-paused'],
        ['stopped', 'jobs-group-row jobs-group-stopped'],
    ]
    assert out['totals'] == [3, 12] and out['many_rows'] == 12
    assert out['filtered'] == ['job-10', 'job-11']
    ### A running job's button is Stop, and its menu has Pause and Restart.
    assert out['row_menu'] == ['stop', 'pause', 'restart']
    ### New job is the page's one button, in its header.
    assert 'No jobs' in out['empty_text'] and 'New job' not in out['empty_text']
    assert out['stopped'] == 9 and out['failing'] == ['job-3']
    ### A job that stopped with a failure is in a group of its own.
    assert out['failing_rows'] == [['job-3', 'job-row job-group-failed', 'Failed']]
    assert 'No stalled jobs' in out['stalled']
    assert ['running', 'jobs-group-row jobs-group-running jobs-group-empty'] in out['empty_groups']
    assert out['filter_hidden'] == [True, False]


def test_users_admin_actions_and_the_last_admin(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
import meerschaum as mrsm
from tests.quick_users import User
from meerschaum.core.User import verify_password
from meerschaum.api import get_api_connector
from meerschaum.api.dash import dash_app
import meerschaum.api.dash.users as users
import meerschaum.api.dash.callbacks.users as cu
from meerschaum.api.dash import sessions

conn = get_api_connector()
out = {}
out['add_admin'] = users.add_user('c-admin', 'correct-horse-1', 'admin', 'admin@example.com', conn=conn)
out['add_user'] = users.add_user('c-user', 'correct-horse-2', 'user', None, conn=conn)
out['add_dupe'] = users.add_user('c-user', 'correct-horse-2', 'user', None, conn=conn)[0]
out['validate'] = [
    users.validate_new_user('', 'correct-horse-1', 'correct-horse-1', None)[0],
    users.validate_new_user('ok', 'abc', 'abc', None)[0],
    users.validate_new_user('ok', 'correct-horse-1', 'different-1', None)[0],
    users.validate_new_user('ok', 'correct-horse-1', 'correct-horse-1', 'not-an-email')[0],
    users.validate_new_user('ok', 'correct-horse-1', 'correct-horse-1', 'ok@example.com')[0],
]
rows = users.get_user_rows(conn)
out['rows'] = [
    {key: r[key] for key in ('username', 'type', 'email', 'role', 'explicit', 'teams')}
    for r in rows if r['username'].startswith('c-')
]
out['guard'] = [
    users.check_last_admin(rows, 'c-admin', new_type='user')[0],
    users.check_last_admin(rows, 'c-admin', deleting=True)[0],
    users.check_last_admin(rows, 'c-user', deleting=True)[0],
    users.check_last_admin(rows, 'c-admin', new_type='admin')[0],
]

### The callbacks: only administrators change users; the only admin is never demoted or deleted.
from meerschaum.api.dash import access
set_who = lambda name, admin=True: setattr(
    access, 'resolve_viewer', lambda *args, _v=access.make_viewer(name, admin=admin), **kwargs: _v,
)
set_who('c-admin', admin=True)
target = lambda name, action: {'username': name, 'action': action}
### The Edit dialog's Save: the type, a role (here the default), no explicit permissions, no teams.
edit = lambda name, user_type, role='default': cu.submit_edit_user(
    1, target(name, 'edit'), user_type, role, [], [], [], 'Everyone', 0, {},
)
out['demote_last'] = str(edit('c-admin', 'user')[1])
out['delete_last'] = str(cu.submit_delete_user(1, target('c-admin', 'delete'), 'c-admin', 0, {})[1])
out['delete_untyped'] = str(cu.submit_delete_user(1, target('c-user', 'delete'), 'wrong', 0, {})[1])

### Sessions of a promoted user keep going with their rights read again; a demoted, reset or
### deleted user's sessions end.
sessions.set_session('00000000-0000-4000-8000-0000000c5e01', {'username': 'c-user', 'admin': False, 'authenticated': False})
promoted = edit('c-user', 'admin')
out['promoted'] = [promoted[0], users.normalize_user_type(conn.get_user_type(User('c-user', instance=conn)))]
out['promoted_session'] = sessions.get_session_data('00000000-0000-4000-8000-0000000c5e01', use_cache=False)
out['demote_now_allowed'] = edit('c-admin', 'user')[0]
sessions.set_session('00000000-0000-4000-8000-0000000c5ea1', {'username': 'c-admin', 'admin': True})
edit('c-admin', 'admin')
set_who('c-user', admin=True)
sessions.set_session('00000000-0000-4000-8000-0000000c5e02', {'username': 'c-user', 'admin': True})
reset = cu.submit_reset_password(1, target('c-user', 'password'), 'brand-new-pass-1', 'brand-new-pass-1', 0,
                                 {'session-id': '00000000-0000-4000-8000-0000000c5e02'})
out['reset'] = reset[0]
out['password'] = verify_password('brand-new-pass-1', conn.get_user_password_hash(User('c-user', instance=conn)))
out['reset_keeps_own_session'] = sessions.get_session_data('00000000-0000-4000-8000-0000000c5e02', use_cache=False) is not None
out['reset_ended_other'] = sessions.get_session_data('00000000-0000-4000-8000-0000000c5e01', use_cache=False) is None
set_who('c-admin', admin=True)
sessions.set_session('00000000-0000-4000-8000-0000000c5e03', {'username': 'c-user'})
deleted = cu.submit_delete_user(1, target('c-user', 'delete'), 'c-user', 0, {})
out['deleted'] = [deleted[0], 'c-user' in (conn.get_users() or [])]
out['deleted_session'] = sessions.get_session_data('00000000-0000-4000-8000-0000000c5e03', use_cache=False)

set_who('bob', admin=False)
out['non_admin'] = str(edit('c-admin', 'user')[1])
print('JSON:' + json.dumps(out, default=str))
'''))
    assert out['add_admin'][0], out['add_admin']
    assert out['add_user'][0], out['add_user']
    assert out['add_dupe'] is False
    assert out['validate'] == [False, False, False, False, True]
    ### A new user has no role of their own: the default role (Editor) applies.
    assert out['rows'] == [
        {'username': 'c-admin', 'type': 'admin', 'email': 'admin@example.com', 'role': 'admin',
         'explicit': True, 'teams': {}},
        {'username': 'c-user', 'type': 'user', 'email': None, 'role': 'editor', 'explicit': False,
         'teams': {}},
    ]
    assert out['guard'] == [False, False, True, True]
    assert 'only admin' in out['demote_last']
    assert 'only admin' in out['delete_last']
    assert 'Type the username' in out['delete_untyped']
    assert out['promoted'] == [False, 'admin']
    assert out['promoted_session'].pop('credential')
    assert out['promoted_session'] == {'username': 'c-user'}
    assert out['demote_now_allowed'] is False
    assert out['reset'] is False
    assert out['password'] is True
    assert out['reset_keeps_own_session'] and out['reset_ended_other']
    assert out['deleted'] == [False, False]
    assert out['deleted_session'] is None
    assert 'Only administrators' in out['non_admin']


@pytest.fixture
def plugins_root():
    """A root and plugins directory of fake installed plugins (Python and Rust) with manifests."""
    scratch = pathlib.Path.home() / '.cache' / 'mrsm-api-host-tests'
    scratch.mkdir(parents=True, exist_ok=True)
    root = pathlib.Path(tempfile.mkdtemp(prefix='mrsm-c-plugins-', dir=scratch))
    plugins = pathlib.Path(tempfile.mkdtemp(prefix='mrsm-c-plugins-dir-', dir=scratch))
    try:
        (plugins / 'py_pkg').mkdir()
        (plugins / 'py_pkg' / '__init__.py').write_text(
            "__version__ = '1.2.3'\nrequired = ['json5_definitely_missing_xyz', 'json']\n"
        )
        (plugins / 'py_file.py').write_text("__version__ = '0.1'\n")
        (plugins / 'rs_single.rs').write_text("// a single-file Rust plugin\n")
        (plugins / 'rs_dir').mkdir()
        (plugins / 'rs_dir' / 'plugin.toml').write_text('name = "rs_dir"\nversion = "0.4.0"\n')
        (plugins / 'not_a_plugin.txt').write_text('ignored\n')
        cache = root / 'cache'
        cache.mkdir()
        (cache / 'plugins_manifest.json').write_text(json.dumps({'plugins': {
            'py_pkg': {
                'name': 'py_pkg', 'version': '1.2.3',
                'required': ['json5_definitely_missing_xyz', 'json', 'plugin:py_file'],
                'data_functions': ['fetch'], 'actions': [{'name': 'py_pkg_report'}],
                'web_pages': ['/dash/py-pkg'], 'api_plugins': ['routes'],
                'mcp_tools': [{'name': 'a'}, {'name': 'b'}], 'connectors': ['pykind'],
            },
            'py_file': {'name': 'py_file', 'version': '0.1', 'import_error': 'ImportError: nope'},
        }}))
        (cache / 'native_plugins_manifest.json').write_text(json.dumps({
            'plugins': {'rs_dir': {'name': 'rs_dir', 'version': '0.4.0', 'actions': [{'name': 'rs_go'}]}},
            'connector_types': {'rskind': {'plugin': 'rs_dir'}},
        }))
        (plugins / '.mrsm_origins.json').write_text(json.dumps({'py_pkg': 'api:mrsm'}))
        yield root, plugins
    finally:
        shutil.rmtree(root, ignore_errors=True)
        shutil.rmtree(plugins, ignore_errors=True)


def test_installed_plugins_list_kinds_versions_and_provides(sandbox, plugins_root):
    root, plugins = plugins_root
    out = extract_json(run_python(root, plugins, '''
import json, re
from meerschaum.api.dash.plugins import build_installed_plugins_table
from meerschaum.api.dash._plugins import _lifecycle as mp
from meerschaum.api.dash._plugins._lifecycle import (
    get_installed_plugins, plugin_kind_label, packages_label,
)
listed = {p['name']: p for p in get_installed_plugins()}
out = {
    'names': sorted(listed),
    'kinds': {name: plugin_kind_label(p) for name, p in listed.items()},
    'versions': {name: p['version'] for name, p in listed.items()},
    'provides': {name: p['provides'] for name, p in listed.items()},
    'packages': {name: packages_label(p) for name, p in listed.items()},
    'origin': listed['py_pkg']['origin'],
    'import_error': listed['py_file']['import_error'],
    'not_loaded': {name: p.get('not_loaded') for name, p in listed.items()},
    'table_admin': str(build_installed_plugins_table(list(listed.values()), admin=True)).count("'plugin-action'"),
    'table_user': str(build_installed_plugins_table(list(listed.values()), admin=False)).count("'plugin-action'"),
    'table_manager': sorted(re.findall("'action': '([a-z]+)'", str(
        build_installed_plugins_table(list(listed.values()), manageable=['py_pkg'])
    ))),
}
print('JSON:' + json.dumps(out))
'''))
    assert out['names'] == ['py_file', 'py_pkg', 'rs_dir', 'rs_single']
    assert out['kinds'] == {
        'py_file': 'Python', 'py_pkg': 'Python',
        'rs_dir': 'Rust (directory)', 'rs_single': 'Rust (single file)',
    }
    assert out['versions'] == {'py_file': '0.1', 'py_pkg': '1.2.3', 'rs_dir': '0.4.0', 'rs_single': None}
    assert out['provides']['py_pkg'] == [
        'Connector: pykind', 'Data source', 'Action: py pkg report', '1 page', 'API routes', '2 MCP tools',
    ]
    assert out['provides']['rs_dir'] == ['Connector: rskind', 'Action: rs go']
    assert out['packages']['py_pkg'] == ['1 of 2 missing', True]
    assert out['packages']['rs_dir'] == ['—', False]
    assert out['origin'] == 'api:mrsm'
    assert out['import_error'] == 'ImportError: nope'
    assert out['not_loaded']['rs_single'] is True and not out['not_loaded']['rs_dir']
    ### Update (with an origin), Install packages (when some are missing) and Uninstall for
    ### administrators only; whoever manages one plugin gets no Install packages.
    assert out['table_admin'] == 6 and out['table_user'] == 0
    assert out['table_manager'] == ['uninstall', 'update']


def test_published_plugins_name_their_publisher_and_offer_edits_to_its_owner(own_sandbox):
    """
    Each row and page names its plugin's own publisher; only that owner may delete it, and edit it
    on its page.
    """
    root, plugins = own_sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.core import Plugin
from tests.quick_users import User
from meerschaum.api import get_api_connector
import meerschaum.api.dash.plugins as dp
import meerschaum.api.dash.users as du
from meerschaum.api.dash._plugins._lifecycle import update_plugin_description

conn = get_api_connector()
for name in ('pub-alice', 'pub-bob'):
    user = User(name, 'correct-horse-9', instance=conn)
    assert conn.register_user(user)[0]
    plugin = Plugin(name.replace('pub-', '') + '_plugin', version='1.0.0')
    plugin.user_id = conn.get_user_id(user)
    assert conn.register_plugin(plugin)[0]

def walk(node):
    if isinstance(node, (list, tuple)):
        for child in node:
            yield from walk(child)
    elif node is not None and not isinstance(node, (str, int, float, bool)):
        yield node
        yield from walk(getattr(node, 'children', None))

def text(node):
    children = getattr(node, 'children', None)
    return children if isinstance(children, str) else ''

def view(part):
    nodes = list(walk(part))
    ids = [n.id for n in nodes if isinstance(getattr(n, 'id', None), dict)]
    return {
        'publisher': [n.children for n in nodes if str(getattr(n, 'href', '')).startswith('/dash/users/')],
        'edit': any(i.get('type') == 'edit-button' for i in ids),
        'delete': [i['index'] for i in ids if i.get('type') == 'plugin-delete'],
    }

class Viewer:
    username = 'pub-alice'

class Rights:
    """Alice, who may see every plugin and manage none."""
    viewer = Viewer()
    manages_everything = can_manage_any = False
    can_see = staticmethod(lambda name: True)
    visible_names = staticmethod(list)
    can_read_source = staticmethod(lambda kind, name=None: False)

names = ('alice_plugin', 'bob_plugin')
out = {
    'rows': {
        name: view(dp.build_repository_table([dp._repository_record(name)], 'pub-alice'))
        for name in names + ('unpublished_plugin',)
    },
    'signed_out': view(dp.build_repository_table([dp._repository_record('unpublished_plugin')], None)),
    'pages': {name: view(dp.build_plugin_detail(name, Rights())) for name in names},
    'listing': view(dp.build_plugins_listing(None, Rights())[0]),
}
out['user_plugins'] = {name: du._get_user_plugins(name) for name in ('pub-alice', 'pub-bob')}
out['edit_own'] = update_plugin_description('alice_plugin', 'mine', 'pub-alice', conn=conn)[0]
out['edit_other'] = update_plugin_description('bob_plugin', 'not mine', 'pub-alice', conn=conn)[0]
out['bob_description'] = conn.get_plugin_attributes(Plugin('bob_plugin')).get('description')
print('JSON:' + json.dumps(out))
'''))
    alice = {'publisher': ['pub-alice'], 'edit': False, 'delete': ['alice_plugin']}
    bob = {'publisher': ['pub-bob'], 'edit': False, 'delete': []}
    nobody = {'publisher': [], 'edit': False, 'delete': []}
    assert out['rows'] == {'alice_plugin': alice, 'bob_plugin': bob, 'unpublished_plugin': nobody}
    assert out['signed_out'] == nobody
    assert out['pages'] == {'alice_plugin': {**alice, 'edit': True}, 'bob_plugin': bob}
    assert out['listing']['delete'] == ['alice_plugin']
    assert out['user_plugins'] == {'pub-alice': ['alice_plugin'], 'pub-bob': ['bob_plugin']}
    assert out['edit_own'] is True and out['edit_other'] is False
    assert out['bob_description'] is None


def test_console_plugin_delete_asks_the_server_as_the_session(sandbox):
    """
    Delete is `DELETE /plugins/{name}` on the session's own credential, and the server's answer
    (a refusal included) is the console's answer. Without a live session nothing is sent.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from unittest import mock
from meerschaum.api.host import _server_client as server_client
from meerschaum.api.host._server_client import InMemoryTransport, use_transport
from meerschaum.api.dash import _server_jobs

def server(request):
    if request.path == '/plugins/bob_plugin':
        return (200, [False, "User 'pub-alice' cannot delete plugin 'bob_plugin'."])
    return (200, [True, "Successfully deleted plugin 'alice_plugin'."])

mints = []
def mint(session_id, **kwargs):
    mints.append(session_id)
    return 'session-token' if session_id == 'live-session' else None

transport = InMemoryTransport(handler=server)
out = {}
with use_transport(transport), \\
     mock.patch.object(server_client, 'mint_session_bound_bearer', side_effect=mint):
    out['own'] = _server_jobs.delete_plugin('alice_plugin', 'live-session')
    out['other'] = _server_jobs.delete_plugin('bob_plugin', 'live-session')
    out['signed_out'] = _server_jobs.delete_plugin('alice_plugin', 'gone-session')
out['requests'] = [
    [r.method, r.path, r.headers.get('authorization')] for r in transport.requests
]
out['mints'] = mints
print('JSON:' + json.dumps(out))
'''))
    assert out['own'] == [True, "Successfully deleted plugin 'alice_plugin'."]
    assert out['other'] == [False, "User 'pub-alice' cannot delete plugin 'bob_plugin'."]
    assert out['signed_out'][0] is False and 'session' in out['signed_out'][1]
    assert out['requests'] == [
        ['DELETE', '/plugins/alice_plugin', 'Bearer session-token'],
        ['DELETE', '/plugins/bob_plugin', 'Bearer session-token'],
    ]
    assert out['mints'] == ['live-session', 'live-session', 'gone-session']


def test_tokens_page_has_a_new_token_button_and_no_caption(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, AS_VIEWER + '''
import json
from meerschaum.api.dash import dash_app, pages
import meerschaum.api.dash.callbacks.tokens as ct
import meerschaum.api.dash.tokens as tokens
from tests.quick_users import User
from meerschaum.api import get_api_connector

def find(component, cid):
    if isinstance(component, (list, tuple)):
        for c in component:
            found = find(c, cid)
            if found is not None: return found
        return None
    if getattr(component, 'id', None) == cid:
        return component
    return find(getattr(component, 'children', None) or [], cid)

button = find(pages.tokens.layout, 'tokens-create-button')
as_viewer()
ct.get_tokens_table = lambda session_id: ([], [])
ct.get_user_from_session = lambda session_id: None
empty = ct.render_tokens(0, {'session-id': 'x'})
conn = get_api_connector()
conn.register_user(User('c-tok-admin', 'correct-horse-1', type='admin', instance=conn))
conn.register_user(User('c-tok-user', 'correct-horse-1', attributes={'scopes': ['pipes:read', 'jobs:read']}, instance=conn))
print('JSON:' + json.dumps({
    'button': button.children,
    'empty': str(empty[0]),
    'form_title': str(empty[1][0]),
    'admin_scopes': tokens.default_token_scopes(User('c-tok-admin', instance=conn))[0],
    'user_scopes': [tokens.default_token_scopes(User('c-tok-user', instance=conn))[0],
                    sorted(tokens.default_token_scopes(User('c-tok-user', instance=conn))[1])],
    'no_auth_scopes': tokens.default_token_scopes(None)[0],
}))
'''))
    assert out['button'] == 'New token'
    assert 'No tokens' in out['empty'] and 'Click' not in out['empty'] and '`+`' not in out['empty']
    assert 'New token' in out['form_title']
    assert out['admin_scopes'] is True and out['no_auth_scopes'] is True
    assert out['user_scopes'] == [False, ['jobs:read', 'pipes:read']]


def test_token_forms_fit_a_phone_and_say_grant_all_in_plain_words(sandbox):
    """
    The New token and Edit token forms share their fields (the IDs the callbacks read): Name and
    Expiration take the full width on phones, the scopes flow in columns set by the stylesheet
    (not a fixed three), the dialogs are fullscreen on phones, and the "Grant all scopes" label
    is plain text.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from types import SimpleNamespace
from meerschaum.api.dash import dash_app, pages
import meerschaum.api.dash.tokens as tokens

def walk(component):
    if isinstance(component, (list, tuple)):
        for child in component:
            yield from walk(child)
        return
    yield component
    children = getattr(component, 'children', None)
    if children is not None and not isinstance(children, (str, int, float)):
        yield from walk(children)

def describe(components):
    ids = {}
    for c in components:
        cid = getattr(c, 'id', None)
        if isinstance(cid, dict):
            ids[cid['type']] = cid['index']
        elif cid:
            ids[cid] = None
    return {
        'ids': ids,
        'switch_labels': [c.label for c in components if type(c).__name__ == 'Switch'],
        'columns': [getattr(c, 'xs', None) for c in components if type(c).__name__ == 'Col'],
        'inline_columns': [c.id for c in components
                           if 'columnCount' in (getattr(c, 'style', None) or {})],
        'checklist_class': [c.class_name for c in components if type(c).__name__ == 'Checklist'],
    }

token = SimpleNamespace(id='11111111-1111-1111-1111-111111111111', label='label', expiration=None,
                        is_valid=True, scopes=['pipes:read'])
edit_modal = tokens.build_edit_token_modal(token)
layout = {getattr(c, 'id', None): c for c in walk(pages.tokens.layout) if isinstance(getattr(c, 'id', None), str)}
print('JSON:' + json.dumps({
    'new': describe(list(walk(tokens.build_tokens_register_input_modal(None)))),
    'edit': describe(list(walk(edit_modal))),
    'fullscreen': [layout['tokens-register-input-modal'].fullscreen,
                   layout['tokens-register-output-modal'].fullscreen, edit_modal.fullscreen],
    'label': tokens.GRANT_ALL_SCOPES_LABEL,
}))
'''))
    fields = {
        'tokens-name-input', 'tokens-expiration-datepickersingle', 'tokens-toggle-scopes-switch',
        'tokens-deselect-scopes-button', 'tokens-scopes-checklist', 'tokens-scopes-checklist-div',
    }
    for form in ('new', 'edit'):
        described = out[form]
        assert fields <= set(described['ids']), (form, described['ids'])
        assert described['switch_labels'] == [out['label']]
        assert described['columns'] == [12, 12]
        assert described['inline_columns'] == []
        assert described['checklist_class'] == ['tokens-scopes-checklist']
    assert {out['edit']['ids'][kind] for kind in fields} == {'11111111-1111-1111-1111-111111111111'}
    assert {out['new']['ids'][kind] for kind in fields} == {None}
    assert '`' not in out['label'] and out['label'].startswith('Grant all scopes')
    assert out['fullscreen'] == ['sm-down', 'sm-down', 'sm-down']
