#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The quick search's answers (`GET /dash/_quick-search`): only what the viewer may see on their
acting team and instance, whatever the browser asks for. `tests/console/test_quick_search.py`
drives the dialog.
"""

from tests.api_host._helpers import run_python, extract_json
from tests.api_host.test_access_console import SEED

SEARCH_SEED = SEED + '''
import dataclasses
from unittest import mock
from meerschaum.api.dash import dash_app, jobs, quick_search
from meerschaum.api.dash.sessions import SESSION_COOKIE_NAME

def ask(who=None, url='/_quick-search', **cookies):
    client = dash_app.server.test_client()
    if who:
        client.set_cookie(SESSION_COOKIE_NAME, SESSIONS[who]['session-id'])
    for name, value in cookies.items():
        client.set_cookie(name.replace('_', '-'), value)
    return client.get(url)

def labels(answer, group):
    return sorted(item['label'] for item in answer['items'] if item['group'] == group)

def pipes(answer):
    return [label.split(' / ')[1] for label in labels(answer, 'Pipes') if label.startswith('ac:src')]
'''


def test_the_answer_holds_only_what_the_viewer_may_see(sandbox):
    root, plugins = sandbox
    (plugins / 'qs_example.py').write_text("__version__ = '0.0.1'\n", encoding='utf-8')
    out = extract_json(run_python(root, plugins, SEARCH_SEED + '''
import os
from meerschaum.connectors import get_connector
get_connector('sql', 'qsprivate', flavor='sqlite', database=os.path.join(os.getcwd(), 'qs.db'), teams=['ops'],
              password='qs-s3cret')
job = jobs.JobSnapshot({'name': 'qs-nightly', 'sysargs': ['show', 'version'],
                        'properties': {'owner': 'ac-other', 'team': 'ops'}})
worker = jobs.JobSnapshot({'name': 'execute-qs', 'properties': {'mrsm_execution': {'kind': 'temporary_execution'}}})
snapshots = {'qs-nightly': job, 'execute-qs': worker}
from meerschaum.core.Pipeline._saved import save_pipeline, registration
from meerschaum.api.dash.pipe_refs import pipe_ref
save_pipeline('qs-ops', [pipe_ref(INSTANCE, 'ac:src', 'ac_every', None)], INSTANCE)
assert registration('qs-ops', INSTANCE).set_access(team='ops')[0]
access.forget()

out = {'anonymous': [ask().status_code, ask(None, '/_quick-search?q=ac').status_code]}
with mock.patch.object(jobs, 'get_job_snapshots', lambda *args, **kwargs: dict(snapshots)):
    for who in SESSIONS:
        response = ask(who)
        answer = response.get_json()
        text = response.get_data(as_text=True)
        out[who] = {
            'status': response.status_code, 'pipes': pipes(answer), 'complete': answer['complete'],
            'failed': answer['failed'], 'pipelines': labels(answer, 'Pipelines'), 'jobs': labels(answer, 'Jobs'),
            'commands': labels(answer, 'Commands'), 'pages': labels(answer, 'Pages'),
            'connector': 'sql:qsprivate' in labels(answer, 'Connectors'),
            'plugin': 'qs_example' in labels(answer, 'Plugins'),
            'leaks': sorted(pipe.metric_key for pipe in PIPES.values()
                            if pipe.metric_key in text and pipe.metric_key not in pipes(answer)),
            'secret': 's3cret' in text or 'qs.db' in text,
            'cache': response.headers['Cache-Control'],
        }
print('JSON:' + json.dumps(out))
'''))
    assert out['anonymous'] == [401, 401]
    sessions = ('admin', 'viewer', 'editor', 'operator', 'manager', 'member', 'other')
    for who in sessions:
        assert out[who]['status'] == 200 and out[who]['failed'] == [], (who, out[who])
        assert out[who]['leaks'] == [] and out[who]['secret'] is False, (who, out[who])
        assert out[who]['complete'] is True and out[who]['cache'] == 'no-store'
        assert 'Pipes' in out[who]['pages'] and 'Switch theme' in out[who]['commands']
        ### The console's own runs are not jobs.
        assert 'execute-qs' not in out[who]['jobs']
    assert out['admin']['pipes'] == ['ac_data', 'ac_every', 'ac_ops', 'ac_secret', 'ac_shared']
    assert out['member']['pipes'] == ['ac_data', 'ac_every', 'ac_secret', 'ac_shared']
    assert out['other']['pipes'] == ['ac_every', 'ac_ops', 'ac_shared']
    for who, sees in (('admin', True), ('other', True), ('member', False), ('viewer', False)):
        assert (out[who]['pipelines'] == ['qs-ops']) is sees, (who, out[who]['pipelines'])
        assert (out[who]['jobs'] == ['qs-nightly']) is sees, (who, out[who]['jobs'])
        assert out[who]['connector'] is sees, who
    ### A viewer is offered no command their role cannot run.
    assert out['viewer']['commands'] == ['Switch theme']
    assert 'New pipe' in out['member']['commands'] and 'New Pipeline' in out['member']['commands']
    assert out['admin']['commands'] == ['New Pipeline', 'New job', 'New pipe', 'Switch theme']
    assert out['admin']['plugin'] is True


def test_the_acting_team_and_instance_narrow_the_answer(sandbox):
    """
    An administrator acting as a team finds only its pipes; a search, or a link the browser says
    was chosen before, never finds a pipe the viewer may not see.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEARCH_SEED + '''
from urllib.parse import quote
out = {'acting': pipes(ask('admin', mrsm_team='data').get_json())}
def found(who, query, **cookies):
    answer = ask(who, '/_quick-search?q=' + quote(query), **cookies).get_json()
    assert all(item['group'] == 'Pipes' for item in answer['items'])
    return [pipes(answer), answer['matching']]
out['search'] = {who: found(who, 'AC_ops') for who in ('admin', 'member', 'viewer', 'other')}
out['search_acting'] = found('admin', 'ac_ops', mrsm_team='data')
out['long'] = ask('member', '/_quick-search?q=' + 'ac ' * 3000).status_code

### An instance with more pipes than one answer holds: only the recent ones are sent first.
links = '&'.join('recent=' + quote(pipes_table.pipe_path('ac:src', PIPES[name].metric_key, None, INSTANCE), safe='')
                 for name in ('ops', 'data'))
with mock.patch.object(quick_search, 'MAX_LOCAL_PIPES', 1):
    for who in ('member', 'other'):
        answer = ask(who, '/_quick-search?' + links).get_json()
        out['recent_' + who] = [answer['complete'], pipes(answer)]

### An instance the viewer may not use is not read.
from meerschaum.api.dash import instances
real = instances._viewer_may_use
with mock.patch.object(instances, '_viewer_may_use', lambda viewer, keys: False):
    answer = ask('member').get_json()
    out['blocked'] = [pipes(answer), labels(answer, 'Pipelines'), found('member', 'ac')[1]]
### One group that cannot be read never hides the others.
with mock.patch.object(pipes_table, 'listing', side_effect=RuntimeError('the database is away')):
    answer = ask('member').get_json()
    out['failed'] = [answer['failed'], 'away' in json.dumps(answer), 'New pipe' in labels(answer, 'Commands')]
print('JSON:' + json.dumps(out))
'''))
    assert 'ac_data' in out['acting'] and 'ac_ops' not in out['acting']
    assert out['search'] == {
        'admin': [['ac_ops'], 1], 'other': [['ac_ops'], 1], 'member': [[], 0], 'viewer': [[], 0],
    }
    assert out['search_acting'] == [[], 0]
    assert out['long'] == 200
    assert out['recent_member'] == [False, ['ac_data']] and out['recent_other'] == [False, ['ac_ops']]
    assert out['blocked'] == [[], [], 0]
    assert out['failed'] == [['Pipes'], False, True]


def test_the_best_matches_come_first_and_are_bounded(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
from meerschaum.api.dash import quick_search as qs, pipes_table as pt
def row(ck, mk, lk=None, tags=()):
    return pt._row('sql:x', ck, mk, lk, list(tags), 'target', {})
rows = [row('sql:main', 'rainfall_daily'), row('sql:main', 'daily'), row('sql:main', 'drain'),
        row('plugin:noaa', 'weather', 'daily_gauge'), row('sql:main', 'other', tags=['daily'])]
def ranked(query):
    return [item['label'] for item in qs.matching_pipes(rows, qs.query_words(query))[0]]
many = [row('sql:main', f'm{i}') for i in range(400)]
items, matching = qs.matching_pipes(many, ['sql:main'])
failing = {rows[2]['ref'], rows[3]['ref']}
found = qs.matching_pipes(rows, ['failing', 'daily'], failing)[0]
### A job that failed is found by either word, one that runs by neither.
from meerschaum.api.dash import access, jobs
states = {'a': 'failed', 'b': 'failing', 'c': 'running'}
access.filter_jobs = lambda viewer, found: found
jobs.get_job_snapshots = lambda *args, **kwargs: states
jobs.is_automatic_job, jobs.job_state = (lambda job: False), (lambda job: job)
words = {item['label']: item['also'] for item in qs._jobs(None)}
print('JSON:' + json.dumps({
    'jobs': words,
    'daily': ranked('daily'), 'rain': ranked('RAIN'), 'two': ranked('noaa daily'), 'none': ranked('daily nothing'),
    'failing': [[item['label'], item['state'], item['kind']] for item in found],
    'keys': [items[0]['keys'], 'state' in items[0]], 'bounded': [len(items), matching], 'words': len(qs.query_words('a ' * 500)),
}))
'''))
    assert out['daily'] == [
        'sql:main / daily', 'sql:main / rainfall_daily', 'plugin:noaa / weather / daily_gauge', 'sql:main / other',
    ]
    assert out['rain'] == ['sql:main / rainfall_daily', 'sql:main / drain']
    assert out['two'] == ['plugin:noaa / weather / daily_gauge'] and out['none'] == []
    ### The state is found like the pipe's own words.
    assert out['failing'] == [['plugin:noaa / weather / daily_gauge', 'Failed', 'bad']]
    assert out['jobs'] == {'a': 'failing failed', 'b': 'failing failed', 'c': 'running'}
    assert out['keys'] == [['sql:main', 'm0'], False]
    assert out['bounded'] == [20, 400] and out['words'] == 8
