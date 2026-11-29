#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Unit and callback tests for `flush_pending` quick-actions on the Pipelines page.
"""

from tests.api_host._helpers import FAKE_VIEWERS, extract_json, run_python


def test_flush_pending_controls_rendering_and_access_mapping(sandbox):
    """
    `build_flush_pending_controls` renders Flush and Accept definition only for
    `flush_pending` / `rebuild_pending`, and wires into `build_plan_table` and the inspector
    `'plan'` section.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, FAKE_VIEWERS + '''
import json
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import access, build_dash_app
build_dash_app()
from meerschaum.api.dash.callbacks import pipeline_flush, pipelines as page

instance = get_api_connector()
pipe = mrsm.Pipe('sql:apihosttest', 'flush_render', 'loc1', instance=instance)
assert pipe.register()[0]
ref = f'{instance}|sql:apihosttest|flush_render|loc1'
admin = access.make_viewer('alice', admin=True)

def walk(node):
    if isinstance(node, (list, tuple)):
        for child in node:
            yield from walk(child)
        return
    if node is None or isinstance(node, (str, int, float, bool)):
        return
    yield node
    children = getattr(node, 'children', None)
    if children is not None:
        yield from walk(children)

def button_summary(tree):
    buttons = {}
    for node in walk(tree):
        node_id = getattr(node, 'id', None)
        if isinstance(node_id, dict) and node_id.get('type') in (
            'pipeline-flush-approve', 'pipeline-flush-accept',
        ):
            buttons[node_id['type']] = {
                'label': node.children,
                'disabled': bool(getattr(node, 'disabled', False)),
                'title': getattr(node, 'title', None),
                'index': node_id['index'],
            }
    return buttons

def has_status_div(tree):
    return any(
        isinstance(getattr(node, 'id', None), dict)
        and node.id.get('type') == 'pipeline-flush-status'
        for node in walk(tree)
    )

controls_flush = pipeline_flush.build_flush_pending_controls(
    pipe, {'pipe_ref': ref, 'action': 'flush_pending'}, admin,
)
controls_legacy = pipeline_flush.build_flush_pending_controls(
    pipe, {'pipe_ref': ref, 'action': 'rebuild_pending'}, admin,
)
non_pending = {
    action: pipeline_flush.build_flush_pending_controls(
        pipe, {'pipe_ref': ref, 'action': action}, admin,
    ) is None
    for action in ('skip', 'incremental', 'backfill', 'flush', 'rebuild', 'root', 'observe')
}

plan_table = page.build_plan_table(
    {
        'nodes': [
            {'pipe_ref': ref, 'action': 'flush_pending', 'reason': 'definition changed'},
            {'pipe_ref': f'{instance}|sql:apihosttest|other|None', 'action': 'skip', 'reason': 'up to date'},
        ],
        'edges': [],
    },
    viewer=admin,
)

fake_viewers(default={'username': 'alice', 'admin': True})
page._engine.plan_graph = lambda *a, **k: {
    'nodes': [{'pipe_ref': ref, 'action': 'flush_pending', 'reason': 'definition changed'}],
    'edges': [],
    'warnings': [],
}
inspector = page.load_inspector_section(
    {'ref': ref, 'token': 'tok-1'}, 'plan', True, 0, {'session-id': 'alice'},
)

print('JSON:' + json.dumps({
    'lock_op': access.PIPE_ACTION_LOCK_OPS.get('flush'),
    'perm': access.PIPE_ACTION_PERMISSIONS.get('flush'),
    'flush_buttons': button_summary(controls_flush),
    'flush_status_div': has_status_div(controls_flush),
    'legacy_buttons': button_summary(controls_legacy),
    'non_pending': non_pending,
    'plan_table_buttons': button_summary(plan_table),
    'inspector_buttons': button_summary(inspector['children']),
}))
'''))
    assert out['lock_op'] == 'flush'
    assert out['perm'] == 'pipes:write'
    assert out['flush_status_div'] is True
    for buttons in (out['flush_buttons'], out['legacy_buttons']):
        assert buttons['pipeline-flush-approve']['label'] == 'Flush'
        assert buttons['pipeline-flush-approve']['disabled'] is False
        assert buttons['pipeline-flush-accept']['label'] == 'Accept definition'
        assert buttons['pipeline-flush-accept']['disabled'] is False
    assert all(out['non_pending'].values())
    assert 'pipeline-flush-approve' in out['plan_table_buttons']
    assert 'pipeline-flush-accept' in out['plan_table_buttons']
    assert 'pipeline-flush-approve' in out['inspector_buttons']
    assert 'pipeline-flush-accept' in out['inspector_buttons']


def test_flush_pending_controls_respect_locks_and_permissions(sandbox):
    """
    `drop`/`clear` locks disable Flush (with a lock refusal title) while leaving Accept definition
    enabled; `sync` locks disable both; viewers without `pipes:write` have both disabled.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, '''
import json
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import access, build_dash_app
build_dash_app()
from meerschaum.api.dash.callbacks import pipeline_flush

instance = get_api_connector()

def walk(node):
    if isinstance(node, (list, tuple)):
        for child in node:
            yield from walk(child)
        return
    if node is None or isinstance(node, (str, int, float, bool)):
        return
    yield node
    children = getattr(node, 'children', None)
    if children is not None:
        yield from walk(children)

def inspect_buttons(pipe, viewer):
    ref = f'{instance}|{pipe.connector_keys}|{pipe.metric_key}|{pipe.location_key}'
    tree = pipeline_flush.build_flush_pending_controls(
        pipe, {'pipe_ref': ref, 'action': 'flush_pending'}, viewer,
    )
    out = {}
    for node in walk(tree):
        node_id = getattr(node, 'id', None)
        if isinstance(node_id, dict) and node_id.get('type') in (
            'pipeline-flush-approve', 'pipeline-flush-accept',
        ):
            out[node_id['type']] = {
                'disabled': bool(getattr(node, 'disabled', False)),
                'title': getattr(node, 'title', None),
            }
    return out

editor = access.make_viewer('bob', role='editor')
readonly = access.make_viewer('carol', role='viewer')

results = {}
for lock_name in ('drop', 'clear', 'sync'):
    p = mrsm.Pipe(
        'sql:apihosttest', f'locked_{lock_name}', instance=instance,
        parameters={'locks': [lock_name]},
    )
    assert p.register()[0]
    results[f'editor_{lock_name}'] = inspect_buttons(p, editor)

unlocked = mrsm.Pipe('sql:apihosttest', 'unlocked_perm', instance=instance)
assert unlocked.register()[0]
results['viewer_unlocked'] = inspect_buttons(unlocked, readonly)
results['editor_unlocked'] = inspect_buttons(unlocked, editor)

print('JSON:' + json.dumps(results))
'''))
    for lock_name in ('drop', 'clear'):
        state = out[f'editor_{lock_name}']
        assert state['pipeline-flush-approve']['disabled'] is True
        assert lock_name in (state['pipeline-flush-approve']['title'] or '').lower()
        assert state['pipeline-flush-accept']['disabled'] is False
        assert state['pipeline-flush-accept']['title'] is None

    sync_state = out['editor_sync']
    assert sync_state['pipeline-flush-approve']['disabled'] is True
    assert 'sync' in (sync_state['pipeline-flush-approve']['title'] or '').lower()
    assert sync_state['pipeline-flush-accept']['disabled'] is True
    assert 'sync' in (sync_state['pipeline-flush-accept']['title'] or '').lower()

    viewer_state = out['viewer_unlocked']
    assert viewer_state['pipeline-flush-approve']['disabled'] is True
    assert 'pipes:write' in (viewer_state['pipeline-flush-approve']['title'] or '')
    assert viewer_state['pipeline-flush-accept']['disabled'] is True
    assert 'pipes:write' in (viewer_state['pipeline-flush-accept']['title'] or '')

    editor_state = out['editor_unlocked']
    assert editor_state['pipeline-flush-approve']['disabled'] is False
    assert editor_state['pipeline-flush-accept']['disabled'] is False


def test_flush_pending_callback_dispatches_execute_args_and_streams(sandbox):
    """
    Clicking Flush invokes `execute.run_action` with `--yes` and clicking Accept definition
    invokes `execute.run_action` with `--skip-flush`, updating stream props on success.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, FAKE_VIEWERS + '''
import json
from types import SimpleNamespace
import dash
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import build_dash_app, execute
build_dash_app()
from meerschaum.api.dash.callbacks import pipeline_flush

instance = get_api_connector()
p_loc = mrsm.Pipe('sql:apihosttest', 'cb_loc', 'west', instance=instance)
p_none = mrsm.Pipe('sql:apihosttest', 'cb_noloc', instance=instance)
assert p_loc.register()[0] and p_none.register()[0]

fake_viewers(default={'username': 'alice', 'role': 'editor'})
calls = []
props = []
dash.set_props = lambda key, value: props.append((key, value))
execute.run_action = lambda args, user, metadata=None: (
    calls.append({'args': args, 'user': user, 'metadata': metadata})
    or {'success': True, 'msg': 'started', 'job': 'exec-flush-1', 'stream': '/logs/exec-flush-1/stream'}
)

ref_loc = f'{instance}|sql:apihosttest|cb_loc|west'
ref_none = f'{instance}|sql:apihosttest|cb_noloc|None'
definition = {'name': 'daily', 'registry': str(instance), 'id': 'p-1', 'revision': 2}

dash.ctx = SimpleNamespace(triggered_id={
    'type': 'pipeline-flush-approve',
    'index': json.dumps(['inspector', ref_loc]),
})
flush_alert = pipeline_flush.handle_flush_pending_action(
    1, 0, 'daily', definition, {'session-id': 's1'},
)

dash.ctx = SimpleNamespace(triggered_id={
    'type': 'pipeline-flush-accept',
    'index': json.dumps(['plan', ref_none]),
})
accept_alert = pipeline_flush.handle_flush_pending_action(
    0, 1, 'daily', definition, {'session-id': 's1'},
)

print('JSON:' + json.dumps({
    'calls': calls,
    'props': props,
    'flush_alert_color': getattr(flush_alert, 'color', None),
    'accept_alert_color': getattr(accept_alert, 'color', None),
}))
'''))
    assert len(out['calls']) == 2
    flush_call, accept_call = out['calls']

    assert flush_call['user'] == 'alice'
    assert flush_call['args'][:11] == [
        'sync', 'pipes', '-i', 'sql:apihosttest', '-c', 'sql:apihosttest',
        '-m', 'cb_loc', '-l', 'west', '--parents=0',
    ]
    assert flush_call['args'][11] == '--yes'
    assert flush_call['args'][12] == '--run-id'
    assert '-flush-' in flush_call['args'][13]
    assert flush_call['metadata']['run_id'] == flush_call['args'][13]
    assert flush_call['metadata']['pipeline']['name'] == 'daily'

    assert accept_call['user'] == 'alice'
    assert accept_call['args'][:11] == [
        'sync', 'pipes', '-i', 'sql:apihosttest', '-c', 'sql:apihosttest',
        '-m', 'cb_noloc', '-l', 'None', '--parents=0',
    ]
    assert accept_call['args'][11] == '--skip-flush'
    assert accept_call['args'][12] == '--run-id'
    assert '-accept-' in accept_call['args'][13]
    assert accept_call['metadata']['run_id'] == accept_call['args'][13]

    prop_keys = [key for key, _ in out['props']]
    assert 'pipeline-node-run' in prop_keys
    assert 'pipeline-node-run-label' in prop_keys
    assert 'pipelines-interval' in prop_keys
    assert out['flush_alert_color'] == 'success'
    assert out['accept_alert_color'] == 'success'


def test_flush_pending_callback_fails_closed_for_unauthorized_and_locked_pipes(sandbox):
    """
    Server-side callback refuses anonymous viewers, viewers without `pipes:write`,
    non-owners on `edit='owner'` pipes, hidden refs, and locked pipes without ever
    calling `execute.run_action`.
    """
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, FAKE_VIEWERS + '''
import json
from types import SimpleNamespace
import dash
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import build_dash_app, execute
build_dash_app()
from meerschaum.api.dash.callbacks import pipeline_flush

instance = get_api_connector()
p_drop = mrsm.Pipe(
    'sql:apihosttest', 'cb_drop_lock', instance=instance,
    parameters={'locks': ['drop']},
)
p_sync = mrsm.Pipe(
    'sql:apihosttest', 'cb_sync_lock', instance=instance,
    parameters={'locks': ['sync']},
)
p_owner = mrsm.Pipe(
    'sql:apihosttest', 'cb_owner_only', instance=instance,
    parameters={'access': {'owner': 'dana', 'visibility': 'everyone', 'edit': 'owner'}},
)
assert p_drop.register()[0] and p_sync.register()[0] and p_owner.register()[0]

calls = []
dash.set_props = lambda *a: None
execute.run_action = lambda *a, **k: (
    calls.append((a, k))
    or {'success': True, 'msg': 'started', 'job': 'exec-should-not-run', 'stream': '/logs/x/stream'}
)

fake_viewers({
    'viewer': {'username': 'carol', 'role': 'viewer'},
    'editor': {'username': 'bob', 'role': 'editor'},
})

def fire(button_type, ref, session_id):
    dash.ctx = SimpleNamespace(triggered_id={
        'type': button_type,
        'index': json.dumps(['inspector', ref]),
    })
    res = pipeline_flush.handle_flush_pending_action(
        1 if button_type == 'pipeline-flush-approve' else 0,
        1 if button_type == 'pipeline-flush-accept' else 0,
        None,
        None,
        ({'session-id': session_id} if session_id is not None else None),
    )
    return {'color': getattr(res, 'color', None), 'text': str(getattr(res, 'children', res))}

ref_drop = f'{instance}|sql:apihosttest|cb_drop_lock|None'
ref_sync = f'{instance}|sql:apihosttest|cb_sync_lock|None'
ref_owner = f'{instance}|sql:apihosttest|cb_owner_only|None'

results = {
    'anon_flush': fire('pipeline-flush-approve', ref_drop, None),
    'viewer_flush': fire('pipeline-flush-approve', ref_owner, 'viewer'),
    'viewer_accept': fire('pipeline-flush-accept', ref_owner, 'viewer'),
    'non_owner_flush': fire('pipeline-flush-approve', ref_owner, 'editor'),
    'non_owner_accept': fire('pipeline-flush-accept', ref_owner, 'editor'),
    'drop_lock_flush': fire('pipeline-flush-approve', ref_drop, 'editor'),
    'sync_lock_flush': fire('pipeline-flush-approve', ref_sync, 'editor'),
    'sync_lock_accept': fire('pipeline-flush-accept', ref_sync, 'editor'),
    'hidden_ref': fire('pipeline-flush-approve', '__hidden__:1', 'editor'),
    'calls_before_accept': len(calls),
}

# A `drop` lock blocks Flush, but still allows Accept definition (`--skip-flush`) for an editor.
results['drop_lock_accept'] = fire('pipeline-flush-accept', ref_drop, 'editor')
results['calls_after_accept'] = len(calls)

print('JSON:' + json.dumps(results))
'''))
    assert out['calls_before_accept'] == 0
    for key in (
        'anon_flush', 'viewer_flush', 'viewer_accept',
        'non_owner_flush', 'non_owner_accept',
        'drop_lock_flush', 'sync_lock_flush', 'sync_lock_accept',
        'hidden_ref',
    ):
        assert out[key]['color'] == 'danger', (key, out[key])
    assert 'drop' in out['drop_lock_flush']['text'].lower()
    assert 'sync' in out['sync_lock_accept']['text'].lower()
    assert out['drop_lock_accept']['color'] == 'success'
    assert out['calls_after_accept'] == 1
