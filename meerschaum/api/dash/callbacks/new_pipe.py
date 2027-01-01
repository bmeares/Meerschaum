#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Preview a query and register a pipe at `/dash/pipes/new`, with an optional first sync.
"""

import dash
from dash.dependencies import Input, Output, State
from dash.exceptions import PreventUpdate
import dash_bootstrap_components as dbc

from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash import access, new_pipe, pipe_detail, pipe_refs
from meerschaum.api.dash.pipes_cache import clear_cache
from meerschaum.api.dash.pipes_table import pipe_path
from meerschaum.api.dash.callbacks.pipe_detail import _start_action
from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_html

html = import_html(check_update=CHECK_UPDATE)


group = CallbackGroup()

group.clientside_callback(
    """
    function(connector) {
        // The query is for `sql:` connectors; the others start from their parameters.
        const keys = String(connector || '').trim();
        const other = !keys.startsWith('sql:') && !'sql:'.startsWith(keys);
        return [other, other];
    }
    """,
    Output('new-pipe-sql', 'hidden'),
    Output('new-pipe-parameters-details', 'open'),
    Input('new-pipe-connector', 'value'),
)


@group.callback(
    Output('new-pipe-preview-result', 'children'),
    Output('new-pipe-columns', 'children'),
    Output('new-pipe-datetime', 'value'),
    Input('new-pipe-preview', 'n_clicks'),
    State('new-pipe-connector', 'value'),
    State('new-pipe-query', 'value'),
    State('new-pipe-instance', 'value'),
    State('new-pipe-datetime', 'value'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def preview_new_pipe(n_clicks, connector_keys, query, instance_keys, datetime_column, session_data):
    """Run the query (first rows only); its columns fill the Datetime and ID pickers."""
    if not n_clicks:
        raise PreventUpdate
    viewer = access.resolve_viewer(session_data)
    allowed, reason = viewer.can_register_pipes()
    if not allowed:
        return alert_from_success_tuple((False, reason)), dash.no_update, dash.no_update
    from meerschaum.api.dash import instances
    try:
        instance_keys = str(instances.get_instance(instance_keys, strict=True))
    except Exception as e:
        return alert_from_success_tuple((False, str(e))), dash.no_update, dash.no_update
    ### The query runs with the connector's credentials: the same checks as a SQL definition.
    df, message = None, new_pipe.preview_refusal(viewer, connector_keys, query, instance_keys)
    if not message:
        df, message = new_pipe.preview_query(connector_keys, query, instance_keys)
    if df is None:
        return (
            dbc.Alert(message, color='danger', id='new-pipe-preview-error'),
            dash.no_update,
            dash.no_update,
        )
    options = [html.Option(value=str(col)) for col in df.columns]
    guess = new_pipe.guess_datetime_column(df)
    return (
        new_pipe.preview_table(df),
        options,
        (guess if guess and not str(datetime_column or '').strip() else dash.no_update),
    )


@group.callback(
    Output('new-pipe-alert', 'children'),
    *(Output(f'new-pipe-{field}-error', 'children') for field in new_pipe.ERROR_FIELDS),
    Output('new-pipe-navigate-store', 'data'),
    Output('pipes-follow-store', 'data'),
    Input('new-pipe-register', 'n_clicks', allow_optional=True),
    Input('new-pipe-register-sync', 'n_clicks', allow_optional=True),
    State('new-pipe-connector', 'value'),
    State('new-pipe-metric', 'value'),
    State('new-pipe-location-key', 'value'),
    State('new-pipe-instance', 'value'),
    State('new-pipe-query', 'value'),
    State('new-pipe-parameters', 'value'),
    State('new-pipe-datetime', 'value'),
    State('new-pipe-id', 'value'),
    State('session-store', 'data'),
    State('new-pipe-team', 'value', allow_optional=True),
    State('new-pipe-visibility', 'value', allow_optional=True),
    prevent_initial_call=True,
)
def register_new_pipe(
    register_clicks, register_sync_clicks, connector_keys, metric_key, location_key, instance_keys,
    query, parameters_text, datetime_column, id_column, session_data, team=None, visibility=None,
):
    """
    Register the pipe (and with Register and sync, start its first sync), then open its page.
    The viewer owns it, in the chosen team (`pipe_writes.register_pipe` checks it all again).
    """
    trigger = dash.callback_context.triggered_id
    clicks = {'new-pipe-register': register_clicks, 'new-pipe-register-sync': register_sync_clicks}
    if not clicks.get(trigger):
        raise PreventUpdate

    def refuse(message=None, **errors):
        """`errors` below their fields, `message` (of no single field) above the buttons."""
        alert = alert_from_success_tuple((False, message)) if message else []
        return (alert, *new_pipe.error_texts(errors), dash.no_update, dash.no_update)

    viewer = access.resolve_viewer(session_data)
    allowed, reason = viewer.can_register_pipes()
    if not allowed:
        return refuse(reason)
    keys, errors = new_pipe.validate_keys(connector_keys, metric_key, location_key)
    if keys is None:
        return refuse(**errors)
    connector_keys, metric_key, location_key = keys
    from meerschaum.api.dash import instances
    try:
        instance_keys = str(instances.get_instance(instance_keys, strict=True))
    except Exception as e:
        return refuse(instance=str(e))
    parameters, message = new_pipe.build_parameters(
        connector_keys, query, datetime_column, id_column, parameters_text,
    )
    if parameters is None:
        return refuse(parameters=message)
    (success, message), pipe = new_pipe.register_pipe(
        connector_keys, metric_key, location_key, instance_keys, parameters,
        viewer=viewer, team=team, visibility=visibility,
    )
    if not success:
        return refuse(metric=message) if 'already registered' in message else refuse(message)
    clear_cache()
    ref = pipe_refs.pipe_ref(instance_keys, connector_keys, metric_key, location_key)
    follow = None
    if trigger == 'new-pipe-register-sync' and viewer.can('pipes:write'):
        sysargs, _ = pipe_detail.action_sysargs(pipe_detail.meta_of(pipe), 'sync')
        store, alert = _start_action(sysargs, 'sync', session_data, ref)
        if store is dash.no_update:
            error = getattr(alert, 'children', None) or 'The sync did not start.'
            follow = {'ref': ref, 'error': f"Registered {pipe}, but the sync did not start: {error}"}
        else:
            follow = store
    href = pipe_path(connector_keys, metric_key, location_key, instance_keys)
    return ([], *new_pipe.error_texts(), href, follow)
