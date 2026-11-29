#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Quick-actions and plan-view helpers for `flush_pending` nodes on the Pipelines page.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

import dash
from dash.dependencies import Input, Output, State, MATCH
from dash.exceptions import PreventUpdate
import dash_bootstrap_components as dbc

from meerschaum.utils.typing import Any, Dict, List, Optional
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import engine as _engine
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.utils.packages import import_html

html = import_html(check_update=CHECK_UPDATE)

#: How often the page polls (ms) a live run that has no event stream (the server refused it).
FALLBACK_POLL_MS: int = 5000
#: How long (seconds) a canvas sync's stream waits for its job to start the run.
NODE_RUN_STREAM_WAIT: int = 30
#: Planned actions that wait for explicit flush approval or definition acceptance.
FLUSH_PENDING_ACTIONS = frozenset({'flush_pending', 'rebuild_pending'})


def _new_run_id(kind: str) -> str:
    return f"{datetime.now(timezone.utc):%Y-%m-%dT%H-%M-%SZ}-{kind}-{uuid.uuid4().hex[:12]}"


def build_flush_pending_controls(
    pipe: Any,
    planned: Optional[Dict[str, Any]],
    viewer: Any = None,
    *,
    scope: str = 'inspector',
) -> Any:
    """
    Compact Flush (`--yes`) and Accept definition (`--skip-flush`) controls for a pipe whose
    planned action is `flush_pending` (or legacy `rebuild_pending`), or `None` otherwise.
    """
    if pipe is None or not isinstance(planned, dict):
        return None
    if planned.get('action') not in FLUSH_PENDING_ACTIONS:
        return None

    from meerschaum.api.dash import access

    resolved_viewer = viewer if viewer is not None else access.current_viewer()
    ref = str(
        planned.get('pipe_ref')
        or access.pipe_ref(
            pipe.instance_keys,
            pipe.connector_keys,
            pipe.metric_key,
            pipe.location_key,
        )
    )
    if not ref or _engine.is_hidden_ref(ref) or ref.count('|') < 3:
        return None

    flush_allowed, flush_reason = access.may_run_pipe_action(resolved_viewer, pipe, 'flush')
    accept_allowed, accept_reason = access.may_run_pipe_action(resolved_viewer, pipe, 'sync')
    key = json.dumps([scope, ref])

    return html.Div(
        [
            html.Div(
                [
                    dbc.Button(
                        'Flush',
                        id={'type': 'pipeline-flush-approve', 'index': key},
                        n_clicks=0,
                        size='sm',
                        color='danger',
                        outline=True,
                        disabled=(not flush_allowed),
                        title=(None if flush_allowed else flush_reason),
                        class_name='pipeline-flush-button',
                    ),
                    dbc.Button(
                        'Accept definition',
                        id={'type': 'pipeline-flush-accept', 'index': key},
                        n_clicks=0,
                        size='sm',
                        color='secondary',
                        outline=True,
                        disabled=(not accept_allowed),
                        title=(None if accept_allowed else accept_reason),
                        class_name='pipeline-accept-definition-button',
                    ),
                ],
                className='pipeline-flush-actions',
            ),
            html.Div(
                id={'type': 'pipeline-flush-status', 'index': key},
                className='pipeline-flush-status',
                role='status',
            ),
        ],
        className='pipeline-flush-controls',
    )


def plan_action_cell(node: Dict[str, Any], viewer: Any = None) -> Any:
    """
    Render the Action cell of one row in the Plan table, appending flush-pending quick-actions
    when the node is waiting for flush approval and visible to `viewer`.
    """
    label = _engine.action_label(node.get('action', ''))
    if not isinstance(node, dict) or node.get('action') not in FLUSH_PENDING_ACTIONS:
        return label
    ref = str(node.get('pipe_ref') or '')
    if not ref or _engine.is_hidden_ref(ref) or ref.count('|') < 3:
        return label
    from meerschaum.api.dash import access

    resolved_viewer = viewer if viewer is not None else access.current_viewer()
    instance, connector, metric, location = _engine.split_ref(ref)
    pipe = access.visible_pipe(connector, metric, location, instance, viewer=resolved_viewer)
    if pipe is None:
        return label
    controls = build_flush_pending_controls(pipe, node, resolved_viewer, scope='plan')
    return [html.Div(label), controls] if controls is not None else label


def build_flush_sysargs(pipe: Any, mode: str, run_id: str) -> List[str]:
    """
    Build `POST /execute` arguments for a flush-pending action:
    - `'flush'`: `sync pipes ... --parents=0 --yes --run-id <run_id>`
    - `'accept'`: `sync pipes ... --parents=0 --skip-flush --run-id <run_id>`

    `--parents=0` routes the single pipe through the Syncing Engine planner without pulling in
    upstream parents or downstream children, so `FlushPending` is flushed or dismissed cleanly.
    """
    if mode not in ('flush', 'accept'):
        raise ValueError(f"Unknown flush action '{mode}'.")
    location = getattr(pipe, 'location_key', None)
    return [
        'sync', 'pipes',
        '-i', str(pipe.instance_keys),
        '-c', str(pipe.connector_keys),
        '-m', str(pipe.metric_key),
        '-l', (str(location) if location not in (None, '') else 'None'),
        '--parents=0',
        ('--yes' if mode == 'flush' else '--skip-flush'),
        '--run-id', str(run_id),
    ]


def _decode_flush_index(index: Any) -> Optional[str]:
    """Extract a non-hidden `pipe_ref` from a flush button's pattern-matching `index`."""
    if not isinstance(index, str) or not index:
        return None
    try:
        decoded = json.loads(index)
    except ValueError:
        decoded = None
    if isinstance(decoded, list) and len(decoded) == 2 and isinstance(decoded[1], str):
        ref = decoded[1]
    else:
        ref = index
    if not ref or _engine.is_hidden_ref(ref) or ref.count('|') < 3:
        return None
    return ref


def handle_flush_pending_action(flush_clicks, accept_clicks, pipeline, definition, session):
    """
    Run a flush-pending quick action through `POST /execute`, re-verifying visibility,
    permissions, edit rights, and locks on the server side.
    """
    from meerschaum.api.dash import access
    from meerschaum.api.dash.execute import run_action

    triggered = dash.ctx.triggered_id
    if not isinstance(triggered, dict):
        raise PreventUpdate
    trigger_type = triggered.get('type')
    if trigger_type == 'pipeline-flush-approve':
        if not flush_clicks:
            raise PreventUpdate
        mode, action_name, label_verb = 'flush', 'flush', 'flush'
    elif trigger_type == 'pipeline-flush-accept':
        if not accept_clicks:
            raise PreventUpdate
        mode, action_name, label_verb = 'accept', 'sync', 'accept definition'
    else:
        raise PreventUpdate

    viewer = access.resolve_viewer(session)
    if not viewer.can_read_pipes:
        return alert_from_success_tuple((False, 'Your account may not access pipes.'))

    ref = _decode_flush_index(triggered.get('index'))
    if ref is None:
        return alert_from_success_tuple((False, 'This Pipe is not available.'))

    try:
        instance, connector, metric, location = _engine.split_ref(ref)
        pipe = access.visible_pipe(connector, metric, location, instance, viewer=viewer)
        if pipe is None:
            raise PermissionError('This Pipe is not available.')
        allowed, reason = access.may_run_pipe_action(viewer, pipe, action_name)
        if not allowed:
            raise PermissionError(reason)

        run_id = _new_run_id('flush' if mode == 'flush' else 'accept')
        args = build_flush_sysargs(pipe, mode, run_id)
        metadata = {
            'run_id': run_id,
            **(
                {
                    'pipeline': {
                        key: definition.get(key)
                        for key in ('name', 'registry', 'id', 'revision')
                    }
                }
                if isinstance(definition, dict) and definition.get('name') == pipeline
                else {}
            ),
        }
        result = run_action(args, viewer.username, metadata=metadata)
        if result['success']:
            label = _engine.ref_label(ref)
            dash.set_props('pipeline-node-run', {'data': {
                'ref': ref,
                'label': label,
                'scope': 'this',
                'run_id': run_id,
                'instance': instance,
                'session_id': (session or {}).get('session-id'),
                'begin': None,
                'end': None,
                'job': result['job'],
                'stream': result['stream'],
                'events_stream': _engine.run_events_stream_path(
                    run_id, instance, wait=NODE_RUN_STREAM_WAIT,
                ),
            }})
            dash.set_props(
                'pipeline-node-run-label',
                {'children': f"{label} · {label_verb} · {run_id} · {result['job']}"},
            )
            dash.set_props('pipelines-interval', {'interval': FALLBACK_POLL_MS})
        msg = result.get('msg') or (
            f"Started {label_verb} as {result['job']}."
            if result['success']
            else f"Could not {label_verb} pipe."
        )
        return alert_from_success_tuple((result['success'], msg))
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))


def register_callbacks(app: Any) -> None:
    """Register the flush-pending quick-action callback on `app` once."""
    if getattr(app, '_mrsm_pipeline_flush_registered', False):
        return
    setattr(app, '_mrsm_pipeline_flush_registered', True)
    app.callback(
        Output({'type': 'pipeline-flush-status', 'index': MATCH}, 'children'),
        Input({'type': 'pipeline-flush-approve', 'index': MATCH}, 'n_clicks'),
        Input({'type': 'pipeline-flush-accept', 'index': MATCH}, 'n_clicks'),
        State('pipeline-saved-name', 'value', allow_optional=True),
        State('pipeline-definition', 'data', allow_optional=True),
        State('session-store', 'data'),
        prevent_initial_call=True,
    )(handle_flush_pending_action)
