#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Pipes table's actions on the selected pipes (`meerschaum.api.dash.pipes_bulk`). The selection
comes from the browser, so the server checks every pipe again: those the viewer may not change are
refused and named, the others run as one job whose command reaches no other pipe.
"""

import itertools
import random

from tests.api_host._helpers import run_python, extract_json
from tests.api_host.test_access_console import SEED

BULK_SEED = SEED + '''
from unittest import mock
from meerschaum.api.dash import execute, pipe_refs, pipes_bulk, pipes_cache
from meerschaum.api.dash.callbacks import pipes_bulk as callbacks

### Everyone sees this one; only its team's managers change it.
assert PIPES['shared'].set_access(edit='owner')[0]
access.forget()
REFS = {name: pipe_refs.pipe_ref(INSTANCE, 'ac:src', pipe.metric_key, None) for name, pipe in PIPES.items()}
GONE = pipe_refs.pipe_ref(INSTANCE, 'ac:src', 'ac_gone', None)
STARTED = []

def run_action(sysargs, username, **kwargs):
    STARTED.append([list(sysargs), username])
    return {'success': True, 'job': 'execute-x', 'stream': '/logs/execute-x/stream'}

execute.run_action = run_action

def names(refused):
    return sorted(label.split("'")[3] for label, _ in refused)
'''


def test_only_the_pipes_the_viewer_may_change_run_and_as_one_job(sandbox):
    """
    A member of `data` selects every pipe there is: those of another team are refused by name (one
    they may see but not change, and one they may not see, which reads as missing), and the
    others run as one job of theirs.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + '''
out = {}
refs = [*REFS.values(), GONE]
for who in SESSIONS:
    STARTED.clear()
    result = pipes_bulk.run(access.resolve_viewer(SESSIONS[who]), SESSIONS[who]['session-id'], conn, refs, 'sync')
    out[who] = {'started': list(STARTED), 'refused': names(result['refused']), 'count': result['count'],
                'success': result['success']}
    if who == 'member':
        out['reasons'] = {label.split("'")[3]: reason for label, reason in result['refused']}
### Only Sync and Verify: nothing else can be asked for.
STARTED.clear()
out['delete'] = pipes_bulk.run(access.SYSTEM, None, conn, refs, 'delete')['success']
out['too_many'] = pipes_bulk.run(access.SYSTEM, None, conn, [GONE] * (pipes_bulk.MAX_SELECTED + 1), 'sync')['message']
out['nothing_started'] = list(STARTED)
print('JSON:' + json.dumps(out))
'''))
    member = out['member']
    assert member['refused'] == ['ac_gone', 'ac_ops', 'ac_shared'] and member['count'] == 3
    assert member['success'] is True and len(member['started']) == 1
    sysargs, username = member['started'][0]
    assert username == 'ac-member'
    assert sysargs == [
        'sync', 'pipes', '-c', 'ac:src', '-m', 'ac_data', 'ac_every', 'ac_secret', '-l', 'None',
        '-i', 'sql:apihosttest',
    ]
    ### A pipe they may not see is not told apart from one that does not exist.
    assert out['reasons']['ac_ops'] == out['reasons']['ac_gone'] != out['reasons']['ac_shared']
    ### Another team's member gets theirs, never `data`'s.
    assert out['other']['refused'] == ['ac_data', 'ac_gone', 'ac_secret', 'ac_shared']
    ### No right to change pipes: everything is refused and nothing starts.
    assert out['viewer'] == {
        'started': [], 'count': 0, 'success': False,
        'refused': ['ac_data', 'ac_every', 'ac_gone', 'ac_ops', 'ac_secret', 'ac_shared'],
    }
    assert out['admin']['refused'] == ['ac_gone'] and len(out['admin']['started']) == 1
    assert out['delete'] is False and 'at most' in out['too_many'] and out['nothing_started'] == []


def test_the_callbacks_check_the_viewer_and_the_acting_team(sandbox):
    """
    The callbacks do nothing for a viewer without `pipes:write` or without a session, whatever
    the browser sends; an administrator acting as a team changes only what that team may; a
    selection of another instance is ignored.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + '''
out = {}
store = {'instance': INSTANCE, 'filters': {}, 'rows_key': [INSTANCE, [], [], [], []]}
selection = {'refs': list(REFS.values())}

def attempt(function, *args):
    try:
        return function(*args)
    except PreventUpdate:
        return 'prevented'

for who, session in {**SESSIONS, 'nobody': {}}.items():
    if who not in ('viewer', 'nobody'):
        continue
    before = conn.get_pipe_attributes(PIPES['every'])['parameters']
    trigger('pipes-bulk-sync.n_clicks')
    calls = [attempt(callbacks.run_on_selected_pipes, 1, None, selection, store, session)]
    trigger('pipes-select-matching.n_clicks')
    calls.append(attempt(callbacks.select_matching_pipes, 1, store, '', 'any', None, None, session))
    for button in ('pipes-bulk-tag', 'pipes-bulk-untag'):
        trigger(button + '.n_clicks')
        calls.append(attempt(callbacks.open_tag_dialog, 1, 1, selection, store, session))
    trigger('pipes-tag-confirm.n_clicks')
    calls.append(attempt(callbacks.change_selected_tags, 1, None, 'add', 'x', None, selection, store, session))
    out[who] = [calls, conn.get_pipe_attributes(PIPES['every'])['parameters'] == before]
out['nothing_started'] = list(STARTED)

with components.console_nav_context('/dash/pipes', SESSIONS['admin']['session-id'], acting_team='data'):
    trigger('pipes-bulk-sync.n_clicks')
    viewer = access.resolve_viewer(SESSIONS['admin'])
    result = pipes_bulk.run(viewer, SESSIONS['admin']['session-id'], conn, list(REFS.values()), 'sync')
    out['acting'] = [viewer.acting_team, names(result['refused']), STARTED[-1][0][5:-4]]
    trigger('pipes-select-matching.n_clicks')
    out['acting_matching'] = [
        ref.split('|')[2] for ref in callbacks.select_matching_pipes(1, store, 'ac_', 'any', None, None, SESSIONS['admin'])['refs']
    ]
### The first pipes are the first as the table is sorted.
pipes_bulk.MAX_SELECTED = 2
trigger('pipes-select-matching.n_clicks')
out['sorted'] = [[ref.split('|')[2] for ref in callbacks.select_matching_pipes(
    1, store, 'ac_', 'any', None, {'column': 'pipe', 'ascending': ascending}, SESSIONS['admin'])['refs']] for ascending in (True, False)]
pipes_bulk.MAX_SELECTED = 2000
### Mine is the current viewer's, whoever listed the pipes.
listed = {**store, 'me': {'username': 'ac-member', 'teams': ['data']}}
out['mine'] = [[ref.split('|')[2] for ref in callbacks.select_matching_pipes(
    1, listed, 'ac_', 'any', 'mine', None, SESSIONS[who])['refs']] for who in ('member', 'admin')]

STARTED.clear()
trigger('pipes-bulk-sync.n_clicks')
other_instance = {'refs': [ref.replace(INSTANCE, 'sql:elsewhere') for ref in REFS.values()] + [None, 3, 'x']}
callbacks.run_on_selected_pipes(1, None, other_instance, store, SESSIONS['admin'])
out['elsewhere'] = list(STARTED)
### The viewer's page has neither checkboxes nor the bar.
from meerschaum.api.dash import dash_app
from meerschaum.api.dash.components import _walk_components
from meerschaum.api.dash.pages import pipes as pages
from meerschaum.api.dash.sessions import SESSION_COOKIE_NAME
for who in ('viewer', 'member'):
    cookie = {'Cookie': f"{SESSION_COOKIE_NAME}={SESSIONS[who]['session-id']}"}
    with dash_app.server.test_request_context('/dash/pipes', headers=cookie):
        layout = pages.layout('/dash/pipes', 'http://localhost/dash/pipes')
    found = {getattr(node, 'id', None) for node in _walk_components(layout) if isinstance(getattr(node, 'id', None), str)}
    out['bar_' + who] = {'pipes-bulk-sync', 'pipes-bulk-tag'} <= found
print('JSON:' + json.dumps(out, default=str))
'''))
    assert out['viewer'] == [['prevented'] * 5, True]
    assert out['nobody'] == [['prevented'] * 5, True]
    assert out['nothing_started'] == [] and out['elsewhere'] == []
    team, refused, selected = out['acting']
    assert team == 'data' and 'ac_ops' in refused and 'ac_shared' in refused
    assert 'ac_data' in selected and 'ac_ops' not in selected and 'ac_shared' not in selected
    assert out['sorted'][0] == sorted(out['sorted'][0]) and out['sorted'][1] == sorted(out['sorted'][1], reverse=True)
    assert out['sorted'][0] != out['sorted'][1]
    assert out['mine'] == [['ac_secret'], []]
    assert 'ac_data' in out['acting_matching'] and 'ac_ops' not in out['acting_matching']
    assert out['bar_member'] is True and out['bar_viewer'] is False


def test_tags_change_only_on_the_pipes_the_viewer_may_edit(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + '''
out = {}
member = access.resolve_viewer(SESSIONS['member'])
def tags():
    return {name: mrsm.Pipe('ac:src', pipe.metric_key, instance=conn).get_parameters(refresh=True).get('tags') or []
            for name, pipe in PIPES.items()}
refs = list(REFS.values())
added = pipes_bulk.change_tag(member, conn, refs, 'nightly')
out['added'] = [added['success'], added['count'], names(added['refused']), tags()]
again = pipes_bulk.change_tag(member, conn, [REFS['data']], 'nightly')
out['again'] = [again['success'], again['count']]
out['offered'] = pipes_bulk.removable_tags(member, conn, refs)
out['offered_other'] = pipes_bulk.removable_tags(access.resolve_viewer(SESSIONS['other']), conn, refs)
removed = pipes_bulk.change_tag(member, conn, refs, 'nightly', remove=True)
out['removed'] = [removed['count'], tags()]
out['problems'] = [bool(pipes_bulk.change_tag(member, conn, refs, tag)['message']) for tag in ('', '_x', 'a,b', '-c', 'x' * 200, 'a\\nb')]
out['unchanged'] = tags()
print('JSON:' + json.dumps(out))
'''))
    mine = {'every': ['nightly'], 'data': ['nightly'], 'secret': ['nightly'], 'ops': [], 'shared': []}
    assert out['added'] == [True, 3, ['ac_ops', 'ac_shared'], mine]
    assert out['again'] == [True, 0]
    assert out['offered'] == [['nightly', 3]]
    ### Another team's tags are not shown either.
    assert out['offered_other'] == [['nightly', 1]]
    assert out['removed'] == [3, {name: [] for name in mine}]
    assert out['problems'] == [True] * 6
    assert out['unchanged'] == {name: [] for name in mine}


def test_the_listing_cache_never_serves_another_viewers_pipes(sandbox):
    """The rows of one page load are shared by its callbacks, but only for the same rights."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + '''
SESSIONS['late'] = sign_in('ac-late', teams={'data': 'member'})
def listed(who, **kwargs):
    return sorted(row['mk'] for row in pipes_table.listing(conn, access.resolve_viewer(SESSIONS[who]), max_age=600)
                  if row['ck'] == 'ac:src')
out = {who: listed(who) for who in ('admin', 'member', 'other', 'late')}
with components.console_nav_context('/dash/pipes', SESSIONS['admin']['session-id'], acting_team='data'):
    out['acting'] = listed('admin')
### A change of rights is seen at once.
assert mrsm.Team('ops', instance=conn).add_members('ac-late', role='member')[0]
access.forget()
out['promoted'] = listed('late')
print('JSON:' + json.dumps(out))
'''))
    assert out['admin'] == ['ac_data', 'ac_every', 'ac_ops', 'ac_secret', 'ac_shared']
    assert out['member'] == ['ac_data', 'ac_every', 'ac_secret', 'ac_shared']
    assert out['other'] == ['ac_every', 'ac_ops', 'ac_shared']
    assert 'ac_ops' not in out['acting'] and 'ac_data' in out['acting']
    ### The private pipe of another member stays hidden.
    assert out['late'] == ['ac_data', 'ac_every', 'ac_shared']
    assert out['promoted'] == ['ac_data', 'ac_every', 'ac_ops', 'ac_shared']


def test_a_command_reaches_exactly_the_selected_pipes(sandbox):
    """`partition()` never reaches a registered pipe that is not selected (random registries)."""
    root, plugins = sandbox
    rng = random.Random(53)
    cases = []
    for _ in range(150):
        keys = [list(key) for key in itertools.product('ab', 'mnop', ['None', 'x', 'y'])]
        registered = rng.sample(keys, rng.randint(1, len(keys)))
        cases.append([rng.sample(registered, rng.randint(1, len(registered))), registered])
    out = extract_json(run_python(root, plugins, f'CASES = {cases!r}\n' + '''
import json
from meerschaum.api.dash import pipes_bulk
wrong = 0
for selected, registered in CASES:
    selected, registered = [{tuple(key) for key in keys} for keys in (selected, registered)]
    reached = [key for cks, mks, lks in pipes_bulk.partition(selected, registered)
               for key in registered if key[0] in cks and key[1] in mks and key[2] in lks]
    wrong += sorted(reached) != sorted(selected)
chain, _ = pipes_bulk.build_sysargs('verify', 'sql:x', [('a', 'm', 'None'), ('b', 'n', 'x')],
                                    [('a', 'm', 'None'), ('b', 'n', 'x'), ('a', 'n', 'x')])
print('JSON:' + json.dumps({'wrong': wrong, 'chain': chain}))
'''))
    assert out['wrong'] == 0
    assert out['chain'].count('+') == 1 and out['chain'][:2] == ['verify', 'pipes']


def test_a_tag_is_added_to_what_a_pipe_says_when_its_turn_comes(sandbox):
    """An edit another user saves while the batch runs is kept."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + '''
admin = access.resolve_viewer(SESSIONS['admin'])
listed = pipes_bulk.check
def check(*args):
    """The pipes as the batch read them; then someone else saves theirs."""
    answer = listed(*args)
    other = mrsm.Pipe('ac:src', PIPES['data'].metric_key, instance=conn)
    other.get_parameters(refresh=True)
    other.parameters['tags'] = ['urgent']
    assert other.edit()[0]
    return answer
pipes_bulk.check = check
result = pipes_bulk.change_tag(admin, conn, [REFS['data'], REFS['every']], 'nightly')
tags = {name: mrsm.Pipe('ac:src', PIPES[name].metric_key, instance=conn).get_parameters(refresh=True).get('tags')
        for name in ('data', 'every')}
print('JSON:' + json.dumps([result['count'], tags]))
'''))
    assert out == [2, {'data': ['urgent', 'nightly'], 'every': ['nightly']}]


def test_changes_of_one_pipe_at_the_same_time_are_both_kept(sandbox):
    """Tags added by several batches at once, and a save of another process between read and write."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + '''
from concurrent.futures import ThreadPoolExecutor
from meerschaum.api.dash import pipe_writes
admin = access.resolve_viewer(SESSIONS['admin'])
added = [f't{i}' for i in range(6)]
with ThreadPoolExecutor(6) as pool:
    counts = list(pool.map(lambda tag: pipes_bulk.change_tag(admin, conn, [REFS['data']], tag)['count'], added))
read = lambda name: mrsm.Pipe('ac:src', PIPES[name].metric_key, instance=conn).get_parameters(refresh=True)

def elsewhere(tag):
    """A save by another process."""
    other = mrsm.Pipe('ac:src', PIPES['every'].metric_key, instance=conn)
    other.get_parameters(refresh=True)
    other.parameters['tags'] = [*(other.parameters.get('tags') or []), tag]
    assert other.edit()[0]
save, saves = pipe_writes.save_parameters, []
def late(*args, **kwargs):
    saves.append(1)
    if len(saves) == 1:
        elsewhere('urgent')
    return save(*args, **kwargs)
pipe_writes.save_parameters = late
raced = pipes_bulk.change_tag(admin, conn, [REFS['every']], 'raced')
once = read('every')['tags']
def always(*args, **kwargs):
    saves.append(1)
    elsewhere(f'x{len(saves)}')
    return save(*args, **kwargs)
pipe_writes.save_parameters = always
given_up = pipes_bulk.change_tag(admin, conn, [REFS['every']], 'late')
print('JSON:' + json.dumps([counts, sorted(read('data')['tags']), added, raced, once, given_up['success'], given_up['refused'][0][1]]))
'''))
    counts, tags, added, raced, once, success, reason = out
    assert counts == [1] * 6 and set(added) <= set(tags)
    assert raced['count'] == 1, raced
    assert once[-2:] == ['urgent', 'raced']
    assert success is False and 'at the same time' in reason


def test_an_editor_saves_only_what_its_user_changed(sandbox):
    """What was saved elsewhere since the editor opened stays, and a key changed in both is not saved."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + """
from meerschaum.api.dash.pipe_writes import replace_parameters
admin = access.resolve_viewer(SESSIONS['admin'])
pipe = lambda: mrsm.Pipe('ac:src', 'ac_edited', instance=conn)
stored = lambda: pipe().get_parameters(apply_symlinks=False, refresh=True)
def saved(mine, elsewhere=None):
    base = {'columns': {'datetime': 'ts', 'id': 'id'}, 'tags': ['a'], 'fetch': {'x': 1}, 'when': '2026-01-01'}
    mrsm.Pipe('ac:src', 'ac_edited', instance=conn).delete()
    assert mrsm.Pipe('ac:src', 'ac_edited', instance=conn, parameters=base).register()[0]
    other = pipe()
    other.get_parameters(refresh=True)
    for key, value in (elsewhere or {}).items():
        other.parameters[key] = value
    assert other.edit()[0]
    success, message = replace_parameters(pipe(), {**base, **mine}, base, viewer=admin)
    now = stored()
    return [success, message, {key: now.get(key) for key in ('columns', 'tags', 'fetch', 'when', 'upsert')}]
out = {
    'tag': saved({'upsert': True}, {'tags': ['a', 'b']}),
    'nested': saved({'columns': {'datetime': 'ts'}}, {'columns': {'datetime': 'ts', 'id': 'id', 'x': 'x'}}),
    'both': saved({'fetch': {'x': 2}}, {'fetch': {'x': 3}}),
    'same': saved({'fetch': {'x': 2}}, {'fetch': {'x': 2}}),
    ### `false`, `0` and `0.0` are not the same value.
    'typed': saved({'fetch': {'x': 3}}, {'fetch': {'x': True}}),
    'boolean': saved({'fetch': {'x': True}}),
    'float': saved({'fetch': {'x': 1.0}}),
}
print('JSON:' + json.dumps(out))
"""))
    columns = {'datetime': 'ts', 'id': 'id'}
    kept = {'columns': columns, 'tags': ['a'], 'fetch': {'x': 1}, 'when': '2026-01-01', 'upsert': None}
    success, _, now = out['tag']
    assert success and now == {**kept, 'tags': ['a', 'b'], 'upsert': True}, out['tag']
    assert out['nested'][0] and out['nested'][2] == {**kept, 'columns': {'datetime': 'ts', 'x': 'x'}}, out['nested']
    success, message, now = out['both']
    assert not success and '`fetch:x`' in message and now == {**kept, 'fetch': {'x': 3}}, out['both']
    assert out['same'][0] and out['same'][2]['fetch'] == {'x': 2}
    assert not out['typed'][0] and out['typed'][2]['fetch']['x'] is True, out['typed']
    assert out['boolean'][0] and out['boolean'][2]['fetch']['x'] is True, out['boolean']
    assert out['float'][0] and isinstance(out['float'][2]['fetch']['x'], float), out['float']


def test_a_text_that_says_nothing_deletes_no_parameters(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + """
from meerschaum.api.dash.new_pipe import parse_parameters_text
texts = ('', '  ', 'null', '# nothing', '{}', 'a: 1')
print('JSON:' + json.dumps([[parse_parameters_text(text, required=required)[0] for text in texts] for required in (True, False)]))
"""))
    assert out == [[None, None, None, None, {}, {'a': 1}], [{}, {}, {}, {}, {}, {'a': 1}]]


def test_only_a_result_says_that_the_pipes_were_synced(sandbox):
    """
    The end of the job's log is not its result: a running job and one whose result is not written
    yet are asked about again, one that is gone is not called synced, and the refused pipes stay.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + '''
from datetime import datetime, timezone
from meerschaum.api.dash import jobs
from meerschaum.api.dash.jobs import JobSnapshot
listed = {}
jobs.get_job_snapshots = lambda **kwargs: dict(listed)
access.filter_jobs = lambda viewer, found: found
started = {'job': 'execute-x', 'action': 'sync', 'count': 2, 'refused': ["Pipe('a', 'b'): no"], 'refused_count': 1}
def asked(state, attempt=0, job='execute-x'):
    listed.clear()
    if state:
        listed['execute-x'] = JobSnapshot({'name': 'execute-x', **state})
    try:
        alert, finished, wait = callbacks.finish_selected_pipes(
            {'job': job, 'attempt': attempt, 'checks': attempt}, started, SESSIONS['admin'])
    except PreventUpdate:
        return 'prevented'
    if isinstance(wait, dict):
        return ['wait', wait['attempt'], wait['checks']]
    text = str(alert)
    return [alert.color, bool(finished), 'Synced 2 pipes' in text, 'no' in text and '1 pipe refused' in text]
### A job that synced one of its pipes succeeds: the pipes' own records say how many failed.
import time
now = time.time()
stamp = lambda ago: datetime.fromtimestamp(now - ago, timezone.utc).isoformat()
bad = lambda ago: {'success': False, 'consecutive_failures': 1, 'last_failure': stamp(ago)}
good = lambda ago: {'success': True, 'consecutive_failures': 0, 'last_attempt': stamp(ago)}
def counted(who, records):
    pipes_cache.clear_cache()
    records = {REFS[name]: record for name, record in records.items()}
    mrsm.get_sync_statuses = lambda instance: records
    refs = [REFS[name] for name in ('data', 'every', 'ops')]
    return list(pipes_bulk.outcomes_since(access.resolve_viewer(SESSIONS[who]), refs, now - 60))
some = {
    'all': counted('admin', {'data': good(5), 'every': good(4), 'ops': good(3)}),
    'one': counted('admin', {'data': bad(5), 'every': good(5)}),
    'before': counted('admin', {'data': bad(500), 'every': good(500), 'ops': good(5)}),
    'hidden': counted('member', {'ops': bad(5), 'data': bad(5)}),
}
### A pipe the job's run skipped, or held back, has no newer record: the run says what became of it.
from meerschaum.api.dash import engine
def ran(*runs):
    engine.get_runs = lambda instance, **kw: [{'run': {'run_id': i, 'started': stamp(ago)}} for i, (ago, _) in enumerate(runs)]
    engine.get_run_detail = lambda instance, run_id, viewer=None: {
        'nodes': [{'pipe_ref': REFS[name], 'status': status} for name, status in runs[run_id][1].items()],
    }
ran((50, dict(every='skipped', ops='upstream_failed')))
some['stages'] = counted('admin', {'data': good(5), 'every': good(500)})
ran((500, dict(every='skipped', ops='upstream_failed')))
some['old_run'] = counted('admin', {'data': good(5), 'every': good(500)})
### The latest run that names a pipe says what became of it.
ran((20, dict(every='upstream_failed')), (50, dict(every='skipped', ops='skipped')))
some['two_runs'] = counted('admin', {'data': good(5), 'every': good(500)})
ran((20, dict(every='flush_pending')), (50, dict(every='skipped', ops='skipped')))
some['pending'] = counted('admin', {'data': good(5), 'every': good(500)})
### Records that cannot be read say nothing: the job's own result is not every pipe's.
def unreadable(instance):
    raise RuntimeError('down')
statuses = mrsm.get_sync_statuses
mrsm.get_sync_statuses = unreadable
some['unreadable'] = list(pipes_bulk.outcomes_since(access.resolve_viewer(SESSIONS['admin']), [REFS['data']], now))
started = {**started, 'refs': [REFS['data'], REFS['every']]}
unread = asked({'status': 'stopped', 'result': [True, 'x']})
mrsm.get_sync_statuses = statuses
started = {**started, 'refs': None}
print('JSON:' + json.dumps({
    'unread': unread,
    'running': asked({'status': 'running'}, attempt=3),
    'unwritten': asked({'status': 'stopped'}),
    'gone': asked(None), 'gone_for_good': asked(None, attempt=pipes_bulk.RESULT_ATTEMPTS),
    'failed': asked({'status': 'stopped', 'result': [False, 'x']}),
    'synced': asked({'status': 'stopped', 'result': [True, 'x']}),
    'another': asked({'status': 'stopped', 'result': [True, 'x']}, job='execute-y'),
    'some': some,
}))
'''))
    assert out['running'] == ['wait', 0, 4]
    assert out['unwritten'] == out['gone'] == ['wait', 1, 1]
    assert out['gone_for_good'] == ['warning', True, False, True]
    assert out['failed'] == ['danger', True, False, True]
    assert out['synced'] == ['warning', True, True, True]
    assert out['another'] == 'prevented'
    assert out['some'] == {
        'all': [0, 0, 3], 'one': [1, 1, 3], 'before': [0, 2, 3], 'hidden': [1, 2, 3], 'unreadable': [0, 1, 1],
        'stages': [1, 0, 3], 'old_run': [0, 2, 3], 'two_runs': [1, 0, 3], 'pending': [0, 1, 3],
    }
    assert out['unread'] == ['warning', True, False, True]


def test_what_waited_on_a_failed_pipe_syncs_after_it_in_the_same_job(sandbox):
    """
    `waiting` pipes join the job only when one command selects exactly these pipes, which then
    follows their graph, and the viewer may sync them all; otherwise only the failed ones sync.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, BULK_SEED + '''
def asked(who, failed, waiting):
    STARTED.clear()
    result = pipes_bulk.run(access.resolve_viewer(SESSIONS[who]), SESSIONS[who]['session-id'], conn,
                            [REFS[name] for name in failed], 'sync', waiting=[REFS[name] for name in waiting])
    return [STARTED[0][0] if STARTED else None, result['count'], [ref.split('|')[2] for ref in result['refs']], names(result['refused'])]
out = {
    'graph': asked('member', ['data'], ['every', 'data']),
    'flat': asked('member', ['data', 'every'], []),
    'blocked_waiting': asked('member', ['data'], ['every', 'shared']),
    'hidden_waiting': asked('member', ['data'], ['ops']),
    'refused_root': asked('member', ['data', 'shared'], ['every']),
}
### Keys that do not combine without reaching another pipe.
keys = [('a', 'm', 'None'), ('b', 'n', 'x')]
others = [('a', 'n', 'x')]
out['apart'] = pipes_bulk.build_sysargs('sync', 'sql:x', keys, keys + others, graph=True)
out['together'] = pipes_bulk.build_sysargs('sync', 'sql:x', [('a', 'm', 'None'), ('a', 'n', 'None')],
                                           [('a', 'm', 'None'), ('a', 'n', 'None')], graph=True)
print('JSON:' + json.dumps(out))
'''))
    sysargs, count, refs, refused = out['graph']
    assert sysargs == ['sync', 'pipes', '-c', 'ac:src', '-m', 'ac_data', 'ac_every', '-l', 'None',
                       '-i', 'sql:apihosttest', '--parents', '0']
    assert count == 2 and sorted(refs) == ['ac_data', 'ac_every'] and refused == []
    assert '--parents' not in out['flat'][0] and out['flat'][1] == 2
    for case in ('blocked_waiting', 'hidden_waiting', 'refused_root'):
        sysargs, count, refs, refused = out[case]
        assert '--parents' not in sysargs and count == 1 and refs == ['ac_data'], out[case]
        assert refused == (['ac_shared'] if case == 'refused_root' else []), case
    assert out['apart'][0] is None and out['apart'][1]
    assert out['together'][0][-2:] == ['--parents', '0'] and '+' not in out['together'][0]
