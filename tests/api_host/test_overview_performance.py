"""Overview reads bounded shared snapshots and rechecks access without a graph walk."""

from tests.api_host._helpers import run_python, check


def test_overview_refresh_shares_one_definition_and_history_read(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
from meerschaum.api.dash import access, attention, engine, overview, performance
from meerschaum.api.dash.callbacks.overview import read_overview
calls = []
definitions = {'daily': {'name': 'daily', 'targets': []}}
runs = [{'run': {'run_id': 'r1', 'targets': ['sql:apihosttest|fixture|a|None'],
                  'selection': {'pipeline_definitions': [{'name': 'daily'}]}},
         'status': 'succeeded', 'counts': {'succeeded': 1}}]
overview._list_pipelines = lambda *a, **kw: calls.append('registry') or definitions
overview._get_runs = lambda *a, **kw: calls.append('history') or runs
overview._get_run_activity = lambda *a, **kw: calls.append('names') or {'names': []}
performance.metrics = lambda *a, **kw: calls.append('metrics') or {'summary': {}, 'series': []}
overview.get_sync_statuses = lambda *a, **kw: calls.append('statuses') or {}
access.visible_registrations = lambda *a, **kw: calls.append('registrations') or [
    ('fixture', str(i), None, {}) for i in range(300)
]
overview.list_jobs = lambda viewer: calls.append('jobs') or {}
def refused(*a, **kw):
    raise AssertionError('The health is read only when a pipe fails.')
engine.get_engine_health = refused
read = read_overview('sql:apihosttest', access.make_viewer('root', admin=True))
# Every read once, for the whole page, however many pipes there are.
assert sorted(calls) == ['history', 'jobs', 'metrics', 'names', 'registrations', 'registry', 'statuses'], calls
assert read['pipes'] == {'total': 300, 'ok': 0, 'failing': 0, 'unrecorded': 300}, read['pipes']
assert read['pipelines']['count'] == 1 and read['pipelines']['latest']['daily']['run_id'] == 'r1'
assert read['runs'][0]['pipeline'] == 'daily'
assert read['attention'] == ([], {'pipe': 0, 'pipeline': 0, 'job': 0}), read['attention']
# Snapshot metadata cannot reveal a Pipeline absent from the viewer's registry list.
assert overview.run_pipeline_name(runs[0], {}) is None

# A read that fails takes its own part with it, and nothing claims that all is well.
def broken(*a, **kw):
    raise RuntimeError('postgresql://bob:hunter2@db/x is gone')
overview.get_sync_statuses = broken
from meerschaum.api.dash.callbacks.overview import build_overview
parts = build_overview(read_overview('sql:apihosttest', access.make_viewer('root', admin=True)))
assert parts['attention'] is None and 'is gone' in str(parts['pipes']) and 'hunter2' not in str(parts)
assert parts['jobs'] is not None and parts['runs'] is not None
'''))


def test_saved_definitions_use_bulk_parameters_without_constructing_pipes(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
import meerschaum as mrsm
from meerschaum.core.Pipeline import _saved
conn = mrsm.get_connector('sql:apihosttest')
for name in ('one', 'two', 'three'):
    pipe = mrsm.Pipe('mrsm', 'pipeline', name, instance=conn,
                     parameters={'pipeline': {'targets': [], 'description': name}})
    assert pipe.register()[0]
def refused(*a, **kw):
    raise AssertionError('Per-Pipe construction or metadata read while listing definitions')
mrsm.get_pipes = refused
conn.get_pipe_attributes = refused
definitions = _saved.list_pipelines(conn)
assert set(definitions) == {'one', 'two', 'three'}
assert all(definition['registry'] == str(conn) for definition in definitions.values())
assert definitions['two']['description'] == 'two'
'''))


def test_run_visibility_is_fresh_targeted_and_different_for_each_viewer(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
import json
import meerschaum as mrsm
from meerschaum.api.dash import access, engine
conn = mrsm.get_connector('sql:apihosttest')
public = mrsm.Pipe('fixture', 'visible', instance=conn,
                   parameters={'access': {'visibility': 'everyone'}})
private = mrsm.Pipe('fixture', 'other-team', instance=conn,
                    parameters={'access': {'visibility': 'team', 'team': 'red', 'owner': 'bob'}})
assert public.register()[0] and private.register()[0]
refs = [f'{conn}|fixture|visible|None', f'{conn}|fixture|other-team|None']
# This policy fixture supplies already-captured evidence through the private native RPC.
# The retained-history lifecycle regression exercises real persisted generation checks.
captured_generations = {'fixture-run': True}
engine._call = lambda name, request: (
    {run_id: captured_generations.get(run_id, False) for run_id in request['run_ids']}
    if name == 'engine_run_generations'
    else [{'run': {'run_id': 'fixture-run', 'targets': refs}, 'status': 'succeeded'}]
)
def no_full_scan(*a, **kw):
    raise AssertionError('Run summary walked every registered pipe')
access.visible_refs = no_full_scan
read = access.registered_pipes
filters, full = [], []
def targeted(instance, **kw):
    # Finding the pipes that share a hidden table reads every pipe, once in a few seconds.
    (filters if kw.get('metric_keys') else full).append(kw)
    return read(instance, **kw)
access.registered_pipes = targeted
alice = access.make_viewer('alice', role='viewer')
first = engine.get_runs(conn, viewer=alice)
assert len(first) == 1 and 'other-team' not in json.dumps(first), first
assert engine.get_runs(conn, viewer=alice) == first
assert (len(filters), len(full)) == (2, 1), (filters, full)
bob = access.make_viewer('bob', role='viewer', teams={'red': 'member'})
assert 'other-team' in json.dumps(engine.get_runs(conn, viewer=bob))
public.parameters['access'] = {'visibility': 'private', 'owner': 'bob'}
assert public.edit(interactive=False)[0]
# The same viewer immediately loses the run; no filtered result is reused from a TTL cache.
assert engine.get_runs(conn, viewer=alice) == []
assert engine.get_runs(conn, viewer=access.make_viewer('nobody', permissions=[])) == []
'''))


def test_list_shaped_backend_keys_refresh_saved_definitions(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
from types import SimpleNamespace
import meerschaum as mrsm
import meerschaum.utils
from meerschaum.core.Pipeline import _saved
conn = mrsm.get_connector('sql:apihosttest')
# Valkey's public wire shape has a fourth placeholder, rather than SQL's bulk metadata.
meerschaum.utils.fetch_pipes_keys = lambda *a, **kw: [('mrsm', 'pipeline', 'daily', {})]
definition = {'targets': [], 'description': 'first'}
def parameters(**kwargs):
    return {'pipeline': dict(definition)} if kwargs.get('refresh') else {}
_saved.registration = lambda *a: SimpleNamespace(get_parameters=parameters)
assert _saved.list_pipelines(conn)['daily']['description'] == 'first'
definition['description'] = 'edited elsewhere'
assert _saved.list_pipelines(conn)['daily']['description'] == 'edited elsewhere'
'''))


def test_pipelines_are_counted_by_their_last_run_of_the_day(sandbox):
    """A Pipeline that runs every few seconds does not hide another one's failure from the counts."""
    root, plugins = sandbox
    check(run_python(root, plugins, '''
from datetime import datetime, timedelta, timezone
from meerschaum.api.dash import overview
from meerschaum.core.Pipeline._engine import call, build_request
now = datetime(2026, 11, 4, 12, 30, tzinfo=timezone.utc)
definitions = {name: {'name': name, 'targets': []} for name in ('Sync pings!', 'daily', 'weekly', 'new')}
assert overview.run_slug('Sync pings!') == 'Sync-pings-'
assert overview.run_slug('***') == 'pipeline'
hour = lambda h: (datetime(2026, 11, 4, 12, tzinfo=timezone.utc) - timedelta(hours=h)).isoformat()
activity = {
    'names': [
        {'name': 'Sync-pings-', 'latest': {'run_id': 'p-new', 'started': hour(0), 'status': 'running'},
         'last_success': {'run_id': 'p-ok', 'started': hour(1), 'status': 'succeeded'}},
        {'name': 'daily', 'latest': {'run_id': 'd', 'started': hour(20), 'status': 'failed'}, 'last_success': None},
        {'name': 'hidden', 'latest': {'run_id': 'h', 'started': hour(3), 'status': 'failed'}, 'last_success': None},
    ],
    'runs': 4325, 'oldest': hour(23), 'truncated': False,
}
### The recent-runs read knows the newest run's worker stopped.
def run(name, run_id, status, started):
    return {'run': {'run_id': run_id, 'started': started, 'targets': [],
                    'selection': {'pipeline_definitions': [{'name': name}]}}, 'status': status, 'counts': {}}
runs = [run('Sync pings!', 'p-new', 'stopped', hour(0)),
        run('weekly', 'w3', 'failed', hour(30)), run('weekly', 'w2', 'failed', hour(200)),
        run('weekly', 'w1', 'succeeded', hour(400)), run('weekly', 'w0', 'failed', hour(600))]
summary = overview.pipelines_summary('sql:apihosttest', definitions=definitions, runs=runs, now=now, activity=activity)
assert summary['count'] == 4
assert summary['states'] == {'failed': 2, 'running': 0, 'succeeded': 0, 'stopped': 1, 'none': 1}, summary['states']
assert set(summary['latest']) == {'Sync pings!', 'daily', 'weekly'}, 'A hidden Pipeline is not named.'
assert summary['latest']['Sync pings!']['last_success'] == hour(1)
### One not run within the day keeps its last recent run: two failures since it succeeded.
weekly = summary['latest']['weekly']
assert (weekly['run_id'], weekly['failures'], weekly['last_success']) == ('w3', 2, hour(400)), weekly

### Without a count (an instance that cannot count), the recent runs are counted.
def unavailable(*args, **kwargs):
    raise RuntimeError('no activity')
overview._get_run_activity = unavailable
summary = overview.pipelines_summary('sql:apihosttest', definitions=definitions, runs=runs, now=now)
assert summary['states']['stopped'] == 1 and summary['states']['failed'] == 1, summary['states']

### The real binding: an empty instance has nothing to count.
real = call('engine_run_activity', dict(build_request('sql:apihosttest'),
                                         since=(now - timedelta(days=1)).isoformat()))
assert set(real) == {'buckets', 'names', 'runs', 'oldest', 'truncated'}, real
'''))


def test_overview_parts_show_each_fact_once_and_leave_out_what_is_zero(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
import json
import plotly.utils
from meerschaum.api.dash import overview
dump = lambda value: json.dumps(value, cls=plotly.utils.PlotlyJSONEncoder)
I = 'sql:apihosttest'
query = 'instance=sql%3Aapihosttest'

pipes = dump(overview.build_pipes_panel({'total': 1205, 'ok': 1200, 'failing': 0, 'unrecorded': 5}, I))
assert '1,205' in pipes and '1,200 synced' in pipes and 'overview-pipes-failing' not in pipes
assert f'/dash/pipes?status=ok&{query}' in pipes and 'status=unrecorded' not in pipes

none = dump(overview.build_pipelines_panel({'count': 0, 'states': {}, 'latest': {}}, I))
assert 'overview-pipelines-total' in none and 'overview-new-pipeline' in none
some = dump(overview.build_pipelines_panel({'count': 2, 'states': {'failed': 2}, 'latest': {}}, I))
assert '2 failed' in some and 'overview-new-pipeline' not in some and f'/dash/pipelines?{query}' in some

### A bar per hour, as high as its share of the busiest one.
hours = [{'ts': f'2026-11-04T{h:02d}:00:00+00:00', 'syncs': h % 5, 'failed': int(h == 4)} for h in range(24)]
activity = dump(overview.build_activity({'summary': {'syncs': 4325, 'failed': 1, 'rows': 0}, 'series': hours}, I))
assert activity.count('"overview-hour"') == 24 and '4,325' in activity
assert activity.count('overview-hour-failed') == 1 and '04:00 UTC: 4 syncs, 1 failed' in activity
assert f'/dash/performance?{query}' in activity
idle = dump(overview.build_activity({'summary': {}, 'series': [{'ts': None, 'syncs': 0}]}))
assert 'overview-hour-ok' not in idle
'''))
