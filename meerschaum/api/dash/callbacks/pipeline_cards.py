"""Expand a Pipeline card and send validated commands to the Terminal."""

from __future__ import annotations

import json
import uuid

import dash
from dash.dependencies import Input, Output, State, ALL, MATCH
from dash.exceptions import PreventUpdate

from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash import sessions

group = CallbackGroup()


@group.callback(
    Output({'type': 'pipeline-card-details', 'index': MATCH}, 'children'),
    Input({'type': 'pipeline-card-accordion', 'index': MATCH}, 'active_item'),
    State('session-store', 'data'), prevent_initial_call=True,
)
def expand_pipeline_card(active, session):
    if not active or not sessions.is_state_authenticated(session):
        raise PreventUpdate
    from meerschaum.api.dash import engine, instances
    from meerschaum.api.dash.pipeline_runs import build_runs_table
    meta = json.loads(dash.ctx.triggered_id['index'])
    return build_runs_table(engine.get_runs(instances.get_instance(meta['instance'], strict=True),
        limit=20, run_name=meta['name']), table_id='pipeline-card-history-' + meta['name'],
        registry=meta['instance'], pipeline=meta['name'])


@group.callback(
    Output('exec-store', 'data', allow_duplicate=True),
    Input({'type': 'manage-pipeline-card', 'name': ALL, 'instance': ALL, 'action': ALL}, 'n_clicks'),
    State('session-store', 'data'), prevent_initial_call=True,
)
def manage_pipeline_card(clicks, session):
    if not any(clicks or []) or not sessions.is_state_authenticated(session):
        raise PreventUpdate
    import shlex
    import time
    from meerschaum.api.dash import execute
    from meerschaum.api.dash.sessions import get_username_from_session
    trigger = dash.ctx.triggered_id
    args = [trigger['action'], 'pipelines', trigger['name'], '-i', trigger['instance']]
    allowed = execute.execution_request('/execute/validate',
        get_username_from_session((session or {}).get('session-id')), method='POST', body={'sysargs': args})
    if not allowed or not allowed[0]:
        raise PreventUpdate
    return {'terminal': True, 'command': shlex.join(args), 'request_id': str(uuid.uuid4()), 'started': time.time()}
