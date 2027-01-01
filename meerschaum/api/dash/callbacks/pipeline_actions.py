"""Plan, copy, rename, clear or drop a saved Pipeline."""

from __future__ import annotations

from urllib.parse import parse_qs, quote

import dash
import dash_bootstrap_components as dbc
from dash import Input, Output, State, html
from dash.exceptions import PreventUpdate

from meerschaum.api.dash import engine, instances, pipeline_access
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.callbacks.pipeline_editor import propose_edge
from meerschaum.api.dash.components import alert_from_success_tuple

group = CallbackGroup()


def pipeline_path(name):
    """The detail page of a Pipeline."""
    return '/dash/pipelines/' + quote(str(name), safe='')


def _instance(search):
    return instances.get_instance(parse_qs((search or '').lstrip('?')).get('instance', [None])[0])


@group.callback(
    Output('pipeline-plan-body', 'children'),
    Input('pipeline-plan-modal', 'is_open'),
    Input('pipeline-definition', 'data'), State('pipelines-location', 'search'), State('session-store', 'data'),
    prevent_initial_call=True,
)
def render_plan(is_open, definition, search, session):
    """The plan of the saved Pipeline: dependency order, actions, readiness and bounds."""
    pipeline_access.require_session(session)
    if not is_open or not definition:
        raise PreventUpdate
    from meerschaum.api.dash.callbacks.pipelines import build_plan_table
    try:
        from meerschaum.api.dash.pipeline_editing import make_pipe
        graph = engine.plan_graph(_instance(search), [make_pipe(ref) for ref in definition.get('targets', [])],
                                  parents=definition.get('parents'), children=definition.get('children'))
        return [build_plan_table(graph, viewer=pipeline_access.viewer_of(session)), *[dbc.Alert(str(message), color='warning') for message in graph['warnings']]]
    except Exception as exc:
        return alert_from_success_tuple((False, f'Could not plan this Pipeline: {exc}'))


@group.callback(
    Output('pipeline-copy-alert', 'children'),
    Input('pipeline-copy-confirm', 'n_clicks'),
    State('pipeline-copy-name', 'value'), State('pipeline-definition', 'data'),
    State('pipelines-location', 'search'), State('session-store', 'data'), prevent_initial_call=True,
)
def copy_selection(clicks, new_name, definition, search, session):
    pipeline_access.require_session(session)
    if not clicks or not definition:
        raise PreventUpdate
    from meerschaum.core.Pipeline._saved import copy_pipeline, validate_name
    try:
        validate_name(new_name or '')
        viewer = pipeline_access.viewer_of(session)
        if not viewer.can('pipes:register'):
            raise PermissionError('Your account may not register Pipelines.')
        pipeline_access.require_members_rights(session, definition['name'], _instance(search), 'pipes:read')
        ### The copy belongs to the viewer from its first registration.
        from meerschaum.api.dash import pipe_writes
        copy_pipeline(definition['name'], new_name, _instance(search),
                      access=pipe_writes.new_access(viewer))
        dash.set_props('pipeline-copy-modal', {'is_open': False})
        dash.set_props('pipelines-navigate', {'data': pipeline_path(new_name)})
        return []
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))


@group.callback(
    Output('pipeline-rename-alert', 'children'),
    Input('pipeline-rename-confirm', 'n_clicks'),
    State('pipeline-rename-name', 'value'), State('pipeline-definition', 'data'),
    State('pipelines-location', 'search'), State('session-store', 'data'), prevent_initial_call=True,
)
def rename_selection(clicks, new_name, definition, search, session):
    pipeline_access.require_session(session)
    if not clicks or not definition:
        raise PreventUpdate
    from meerschaum.core.Pipeline._saved import rename_pipeline, validate_name
    try:
        validate_name(new_name or '')
        pipeline_access.require_pipeline_rights(session, definition['name'], _instance(search), 'pipes:write')
        rename_pipeline(definition['name'], new_name, _instance(search),
                        expected_revision=definition.get('revision'))
        dash.set_props('pipeline-rename-modal', {'is_open': False})
        dash.set_props('pipelines-navigate', {'data': pipeline_path(new_name)})
        return []
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))


@group.callback(
    Output('pipeline-destructive-confirm', 'displayed'),
    Output('pipeline-destructive-confirm', 'message'),
    Output('pipeline-destructive-action', 'data'),
    Input('pipeline-manage-clear', 'n_clicks'), Input('pipeline-manage-drop', 'n_clicks'),
    State('pipeline-definition', 'data'), State('session-store', 'data'), prevent_initial_call=True,
)
def confirm_destructive(clear, drop, definition, session):
    """Clear and Drop name what they touch: the explicit members' data, never registrations."""
    pipeline_access.require_session(session)
    action = {'pipeline-manage-clear': 'clear', 'pipeline-manage-drop': 'drop'}.get(dash.ctx.triggered_id)
    if not action or not definition or not (clear or drop):
        raise PreventUpdate
    members = definition.get('targets', [])
    verb = 'Delete the rows of' if action == 'clear' else 'Drop the tables of'
    return True, (
        f"{verb} the {len(members)} explicit member" + ('' if len(members) == 1 else 's')
        + f" of Pipeline('{definition['name']}') on {definition['registry']}? "
        + "Registrations and the Pipeline are kept."
    ), {'action': action, **{key: definition.get(key) for key in ('name', 'registry', 'revision')}}


@group.callback(
    Output('pipeline-edit-alert', 'children'),
    Input('pipeline-destructive-confirm', 'submit_n_clicks'),
    Input('pipeline-edge-proposal', 'data'),
    State('pipeline-destructive-action', 'data'), State('pipeline-definition', 'data'),
    State('pipeline-draft', 'data'), State('session-store', 'data'), prevent_initial_call=True,
)
def run_destructive_or_propose_edge(submit, proposal, target, definition, draft, session):
    pipeline_access.require_session(session)
    if dash.ctx.triggered_id == 'pipeline-edge-proposal':
        return propose_edge(proposal, draft)
    if not submit or not target or not definition:
        raise PreventUpdate
    from meerschaum.api.dash.execute import run_action
    from meerschaum.api.dash.sessions import get_username_from_session
    try:
        if target.get('revision') != definition.get('revision') or target.get('name') != definition.get('name'):
            raise ValueError('The Pipeline changed; review again.')
        ### Clear and Drop touch every member: the viewer must see and may change each one.
        if target.get('action') not in ('clear', 'drop'):
            raise ValueError('Choose Clear or Drop.')
        pipeline_access.require_members_rights(
            session, target['name'], target['registry'],
            'pipes:delete' if target['action'] == 'clear' else 'pipes:drop',
        )
        result = run_action([target['action'], 'pipelines', target['name'], '-i', target['registry'], '--yes'],
                            get_username_from_session((session or {}).get('session-id')))
        if not result['success']:
            return alert_from_success_tuple((False, result['msg']))
        return dbc.Alert([f"Started {target['action']} as ", html.A(result['job'], href='/dash/jobs'), '.'],
                         color='info', dismissable=True)
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))
