"""Read, edit, query, sync and download data from pipe cards."""

from __future__ import annotations

import json

import dash
from dash.dependencies import Input, Output, State, ALL, MATCH
from dash.exceptions import PreventUpdate

from meerschaum.api import debug, CHECK_UPDATE
from meerschaum.api.dash import editors
from meerschaum.api.dash._support import set_pipe_query, get_pipe_query
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.pipes import pipe_from_ctx, accordion_items_from_pipe
from meerschaum.utils.misc import string_to_dict
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.utils.warnings import warn

dcc, html = import_dcc(check_update=CHECK_UPDATE), import_html(check_update=CHECK_UPDATE)

group = CallbackGroup()


@group.callback(
    Output("download-dataframe-csv", "data"),
    Input({'type': 'pipe-download-csv-button', 'index': ALL}, 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def download_pipe_csv(n_clicks, session_store_data):
    """
    Download the most recent chunk as a CSV file, only for a click on Download CSV.

    Dash also runs this callback when a layout chunk (the pipe page's Data tab) adds a button
    while the `dcc.Download` stays outside that chunk, whatever `prevent_initial_call` says. The
    triggering value then is the new button's `n_clicks` (`None` or `0`), never a click.
    """
    ctx = dash.callback_context.triggered
    clicks = ctx[0]['value'] if ctx else None
    if isinstance(clicks, bool) or not isinstance(clicks, int) or clicks < 1:
        raise PreventUpdate
    from meerschaum.api.dash import access
    if not access.resolve_viewer(session_store_data).can_read_pipes:
        raise PreventUpdate
    pipe = pipe_from_ctx(ctx, 'n_clicks')
    if pipe is None:
        raise PreventUpdate
    bounds = pipe.get_chunk_bounds(bounded=True, debug=debug)
    if not bounds:
        raise PreventUpdate
    begin, end = bounds[-1]
    filename = str(editors.shown(access.current_viewer(), pipe).target) + f" {begin} - {end}.csv"
    try:
        docs = pipe.get_data(begin=begin, end=end, as_docs=True, debug=debug)
    except Exception as e:
        warn(f"Failed to fetch data for CSV download of {pipe}:\n{e}", stack=False)
        docs = None
    if docs is not None:
        from meerschaum.api.dash._table_format import docs_to_csv
        fallback = list((pipe.get_columns_types(debug=debug) or {}).keys()) if not docs else None
        return dcc.send_string(docs_to_csv(docs, fallback_columns=fallback), filename)
    raise PreventUpdate


@group.callback(
    Output({'type': 'pipe-accordion', 'index': MATCH}, 'children'),
    Input({'type': 'pipe-accordion', 'index': MATCH}, 'active_item'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def update_pipe_accordion(item, session_store_data):
    """
    Expand the pipe accordion item and lazy load.
    """
    if item is None:
        raise PreventUpdate

    ctx = dash.callback_context.triggered
    if ctx[0]['value'] is None:
        raise PreventUpdate
    pipe = pipe_from_ctx(ctx, 'active_item')
    if pipe is None:
        raise PreventUpdate

    ### Its editors (parameters, rows, parents and children) are for those who may change it.
    from meerschaum.api.dash import access
    authenticated = access.can_edit_pipe(access.resolve_viewer(session_store_data), pipe, instance=pipe.instance_keys)
    return accordion_items_from_pipe(pipe, active_items=[item], authenticated=authenticated)


@group.callback(
    Output({'type': 'update-parameters-success-div', 'index': MATCH}, 'children'),
    Output({'type': 'parameters-editor', 'index': MATCH}, 'value', allow_duplicate=True),
    Output({'type': 'parameters-base', 'index': MATCH}, 'data'),
    Input({'type': 'update-parameters-button', 'index': MATCH}, 'n_clicks'),
    State({'type': 'parameters-editor', 'index': MATCH}, 'value'),
    State({'type': 'parameters-base', 'index': MATCH}, 'data'),
    State({'type': 'parameters-draft', 'index': MATCH}, 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def update_pipe_parameters_click(n_clicks, parameters_editor_text, base_text, draft, session_store_data):
    """Save what was changed in the parameters editor (its checks: `pipe_writes`)."""
    if not n_clicks:
        raise PreventUpdate
    from meerschaum.api.dash import access
    viewer = access.resolve_viewer(session_store_data)
    allowed, reason = viewer.can_write_pipes()
    if not allowed:
        return alert_from_success_tuple((False, reason)), dash.no_update, dash.no_update
    triggered = dash.callback_context.triggered
    if triggered[0]['value'] is None:
        raise PreventUpdate
    pipe = pipe_from_ctx(triggered, 'n_clicks')
    if pipe is None:
        raise PreventUpdate

    if draft:  ### Resolved values are shown, even if the switch is off by now.
        refused = (False, "Turn off Show resolved values to save the parameters.")
        return alert_from_success_tuple(refused), dash.no_update, dash.no_update
    result, text, base = editors.save_parameters_text(pipe, parameters_editor_text, base_text, viewer)
    return alert_from_success_tuple(result), text, base


@group.callback(
    Output({'type': 'update-sql-success-div', 'index': MATCH}, 'children'),
    Input({'type': 'update-sql-button', 'index': MATCH}, 'n_clicks'),
    State({'type': 'sql-editor', 'index': MATCH}, 'value'),
    State({'type': 'sql-draft', 'index': MATCH}, 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def update_pipe_sql_click(n_clicks, sql_editor_text, draft, session_store_data):
    """Save a pipe's SQL definition (`pipes:define_sql` and the SQL guard: `pipe_writes`)."""
    if not n_clicks:
        raise PreventUpdate
    from meerschaum.api.dash import access, pipe_writes
    viewer = access.resolve_viewer(session_store_data)
    allowed, reason = viewer.can_write_pipes()
    if not allowed:
        return alert_from_success_tuple((False, reason))
    triggered = dash.callback_context.triggered
    if triggered[0]['value'] is None:
        raise PreventUpdate
    pipe = pipe_from_ctx(triggered, 'n_clicks')
    if pipe is None:
        raise PreventUpdate

    if draft:
        success, msg = False, "Turn off Show resolved query to save the definition."
    elif sql_editor_text is None:
        success, msg = False, f"Unable to update SQL definition for {pipe}."
    else:
        try:
            success, msg = set_pipe_query(
                pipe, sql_editor_text,
                save=lambda patch: pipe_writes.update_parameters(
                    pipe, patch, viewer=viewer,
                ),
            )
        except Exception as e:
            success, msg = False, f"Invalid SQL query:\n{e}"

    return alert_from_success_tuple((success, msg))


@group.callback(
    Output({'type': 'sql-editor', 'index': MATCH}, 'value'),
    Output({'type': 'sql-editor', 'index': MATCH}, 'readOnly'),
    Output({'type': 'sql-draft', 'index': MATCH}, 'data'),
    Input({'type': 'resolve-symlinks-switch', 'index': MATCH}, 'value'),
    State({'type': 'sql-editor', 'index': MATCH}, 'value'),
    State({'type': 'sql-editor', 'index': MATCH}, 'readOnly'),
    State({'type': 'sql-draft', 'index': MATCH}, 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def toggle_sql_symlinks(resolved, text, read_only, draft, session_store_data):
    """Show the pipe's saved SQL definition with its references resolved, or the editor's text."""
    return editors.resolved_view(
        resolved, text, read_only, draft,
        pipe_from_ctx(dash.callback_context.triggered, 'value'), session_store_data,
        lambda pipe: get_pipe_query(pipe, apply_symlinks=True),
    )


@group.callback(
    Output({'type': 'sync-success-div', 'index': MATCH}, 'children'),
    Input({'type': 'update-sync-button', 'index': MATCH}, 'n_clicks'),
    State({'type': 'sync-editor', 'index': MATCH}, 'value'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def sync_documents_click(n_clicks, sync_editor_text, session_store_data):
    """Sync rows into the pipe: `pipes:write`, edit rights and no `sync` lock."""
    if not n_clicks:
        raise PreventUpdate
    from meerschaum.api.dash import access
    viewer = access.resolve_viewer(session_store_data)
    if not viewer.signed_in and not viewer.no_auth:
        return alert_from_success_tuple((False, "You are not authenticated."))
    triggered = dash.callback_context.triggered
    if triggered[0]['value'] is None:
        raise PreventUpdate
    pipe = pipe_from_ctx(triggered, 'n_clicks')
    if pipe is None:
        raise PreventUpdate
    allowed, reason = access.may_run_pipe_action(viewer, pipe, 'sync')
    if not allowed:
        return alert_from_success_tuple((False, reason))

    try:
        msg = '... '
        docs = json.loads(sync_editor_text)
    except Exception as e:
        docs = None
        msg = str(e)

    if docs is None:
        try:
            lines = sync_editor_text.splitlines()
            docs = [string_to_dict(line) for line in lines]
            msg = '... '
        except Exception:
            docs = None

    if docs is None:
        success, msg = False, (msg + f"Unable to sync documents to {pipe}.")
    else:
        try:
            success, msg = pipe.sync(docs, debug=debug)
        except Exception as e:
            import traceback
            traceback.print_exc()
            success, msg = False, f"Encountered exception:\n{e}"

    return alert_from_success_tuple((success, msg))

@group.callback(
    Output({'type': 'query-result-div', 'index': MATCH}, 'children'),
    Input({'type': 'query-data-button', 'index': MATCH}, 'n_clicks'),
    State({'type': 'query-editor', 'index': MATCH}, 'value'),
    State({'type': 'limit-input', 'index': MATCH}, 'value'),
    State({'type': 'query-data-begin-input', 'index': MATCH}, 'value'),
    State({'type': 'query-data-end-input', 'index': MATCH}, 'value'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def query_data_click(
    n_clicks,
    query_editor_text,
    limit_value,
    begin,
    end,
    session_store_data,
):
    triggered = dash.callback_context.triggered
    if triggered[0]['value'] is None:
        raise PreventUpdate
    from meerschaum.api.dash import access
    if not access.resolve_viewer(session_store_data).can_read_pipes:
        return alert_from_success_tuple((False, "You are not authenticated."))
    pipe = pipe_from_ctx(triggered, 'n_clicks')
    if pipe is None:
        raise PreventUpdate

    try:
        params_query = string_to_dict(query_editor_text)
    except Exception as e:
        return alert_from_success_tuple((False, f"Invalid query:\n{e}"))

    from meerschaum.api.dash._table_format import clamp_query_limit, docs_to_table
    limit_value = clamp_query_limit(limit_value)

    ### Database errors raise: show them instead of failing the callback.
    try:
        docs = pipe.get_data(
            params=params_query, begin=begin, end=end,
            limit=limit_value, order='desc', as_docs=True, debug=debug,
        )
    except Exception as e:
        return alert_from_success_tuple((False, f"Failed to read {pipe}:\n{e}"))
    if not docs:
        return [html.P("No data returned.")]
    return docs_to_table(docs)


group.clientside_callback(
    """
    function(n_clicks_arr, url){
        display_block = {"display": "block"};

        var clicked = false;
        for (var i = 0; i < n_clicks_arr.length; i++){
            if (n_clicks_arr[i]){
                clicked = true;
                break;
            }
        }
        if (!clicked){ return dash_clientside.no_update; }

        const triggered_id = dash_clientside.callback_context.triggered_id;
        const action = triggered_id["action"];
        // Every other action of the menu runs through the server (callbacks/execute.py).
        if (action != "python"){ return dash_clientside.no_update; }
        const pipe_meta = JSON.parse(triggered_id["index"]);

        iframe = document.getElementById('webterm-iframe');
        if (!iframe){ return dash_clientside.no_update; }
        var location = pipe_meta.location_key;
        if (!pipe_meta.location_key){
            location = "None";
        }

        var subaction = "pipes";
        if (action == "python"){
            subaction = (
                '"' + "pipe = mrsm.Pipe('"
                + pipe_meta.connector_keys
                + "', '"
                + pipe_meta.metric_key
                + "'"
            );
            if (location != "None"){
                subaction += ", '" + location + "'";
            }
            subaction += ", instance='" + pipe_meta.instance_keys + "')" + '"';
        }

        iframe.contentWindow.postMessage(
            {
                action: action,
                subaction: subaction,
                connector_keys: [pipe_meta.connector_keys],
                metric_keys: [pipe_meta.metric_key],
                location_keys: [pipe_meta.location_key],
                instance: pipe_meta.instance_keys,
            },
            url
        );
        dash_clientside.set_props("webterm-div", {"style": display_block});
        return [];
    }
    """,
    Output('content-div-right', 'children'),
    Input({'type': 'manage-pipe-button', 'index': ALL, 'action': ALL}, 'n_clicks'),
    State('mrsm-location', 'href'),
)
