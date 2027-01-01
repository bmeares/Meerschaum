"""Switch pipe editor formats, resolve parameter references and request a row count."""

from __future__ import annotations

import dash
from dash.dependencies import Input, Output, State, MATCH
from dash.exceptions import PreventUpdate

from meerschaum.api import debug
from meerschaum.api.dash import editors
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.pipes import pipe_from_ctx, get_backtrack_text
from meerschaum.utils.typing import Optional

group = CallbackGroup()


@group.callback(
    Output({'type': 'parameters-editor', 'index': MATCH}, 'value'),
    Input({'type': 'parameters-as-yaml-button', 'index': MATCH}, 'n_clicks'),
    Input({'type': 'parameters-as-json-button', 'index': MATCH}, 'n_clicks'),
    State({'type': 'parameters-editor', 'index': MATCH}, 'value'),
    prevent_initial_call=True,
)
def parameters_as_yaml_or_json_click(yaml_n_clicks, json_n_clicks, text):
    """Write the parameters editor's text, with what was changed in it, as YAML or JSON."""
    from meerschaum.api.dash.new_pipe import parse_parameters_text
    parameters, _ = parse_parameters_text(text, required=True)
    if parameters is None or not (yaml_n_clicks or json_n_clicks):
        raise PreventUpdate
    as_json = dash.callback_context.triggered_id['type'] == 'parameters-as-json-button'
    return editors.parameters_text(parameters, as_json)


@group.callback(
    Output({'type': 'parameters-editor', 'index': MATCH}, 'value', allow_duplicate=True),
    Output({'type': 'parameters-editor', 'index': MATCH}, 'readOnly'),
    Output({'type': 'parameters-draft', 'index': MATCH}, 'data'),
    Input({'type': 'resolve-symlinks-parameters-switch', 'index': MATCH}, 'value'),
    State({'type': 'parameters-editor', 'index': MATCH}, 'value'),
    State({'type': 'parameters-editor', 'index': MATCH}, 'readOnly'),
    State({'type': 'parameters-draft', 'index': MATCH}, 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def toggle_parameters_symlinks(resolved, text, read_only, draft, session_store_data):
    """Show the pipe's saved parameters with their references resolved, or the editor's text."""
    as_json = str(text or '').lstrip().startswith('{')

    def show(pipe):
        parameters = dict(pipe.get_parameters(apply_symlinks=True, refresh=True))
        ### Where the references were: not a parameter.
        parameters.pop('_symlinks', None)
        return editors.parameters_text(parameters, as_json)

    return editors.resolved_view(
        resolved, text, read_only, draft,
        pipe_from_ctx(dash.callback_context.triggered, 'value'), session_store_data, show,
    )


@group.callback(
    Output({'type': 'sync-editor', 'index': MATCH}, 'value'),
    Input({'type': 'sync-as-json-button', 'index': MATCH}, 'n_clicks'),
    Input({'type': 'sync-as-lines-button', 'index': MATCH}, 'n_clicks'),
    prevent_initial_call=True,
)
def sync_as_json_or_lines_click(
    json_n_clicks: Optional[int],
    lines_n_clicks: Optional[int],
):
    """
    When the `YAML` button is clicked under the parameters editor, switch the content to YAML.
    """
    if not json_n_clicks and not lines_n_clicks:
        raise PreventUpdate

    triggered = dash.callback_context.triggered
    if triggered[0]['value'] is None:
        raise PreventUpdate

    as_lines = 'lines' in triggered[0]['prop_id']
    pipe = pipe_from_ctx(triggered, 'n_clicks')
    if pipe is None:
        raise PreventUpdate

    return get_backtrack_text(pipe, lines=as_lines)


@group.callback(
    Output({'type': 'calculate-rowcount-div', 'index': MATCH}, 'children'),
    Input({'type': 'calculate-rowcount-button', 'index': MATCH}, 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def calculate_rowcount_button_click(n_clicks: int, session_store_data):
    """
    Calculate the rowcount for the pipe.
    """
    if not n_clicks:
        raise PreventUpdate

    from meerschaum.api.dash import access
    if not access.resolve_viewer(session_store_data).can_read_pipes:
        raise PreventUpdate

    triggered = dash.callback_context.triggered
    if triggered[0]['value'] is None:
        raise PreventUpdate

    pipe = pipe_from_ctx(triggered, 'n_clicks')
    if pipe is None:
        raise PreventUpdate

    try:
        rowcount = pipe.get_rowcount(debug=debug)
        return f"{rowcount:,}"
    except Exception as e:
        return (
            alert_from_success_tuple((False, f"Failed to calculate row count: {e}"))
        )
