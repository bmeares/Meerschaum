#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Define the callbacks for the tokens page.
"""

import json
from typing import Optional, List, Dict, Any, Tuple
from datetime import datetime

import dash
from dash.dependencies import Input, Output, State, MATCH, ALL
from dash.exceptions import PreventUpdate
import dash_bootstrap_components as dbc
import dash.html as html

from meerschaum.api import get_api_connector, debug
from meerschaum.api.dash import ui
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.sessions import get_user_from_session
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.tokens import (
    get_tokens_table,
    build_tokens_register_input_modal,
    build_tokens_register_output_modal,
    check_token_access,
)
from meerschaum.api.dash.mcp_details import (
    FILL_SNIPPETS_JS,
    KEY_CLIPBOARD_KIND,
    mcp_component_id,
)
from meerschaum._internal.static import STATIC_CONFIG
from meerschaum.core import Token

group = CallbackGroup()


@group.callback(
    Output('tokens-output-div', 'children'),
    Output('tokens-register-input-modal', 'children'),
    Output('tokens-alert-div', 'children'),
    Input('tokens-refresh', 'data'),
    State('session-store', 'data'),
)
def render_tokens(
    refresh: Optional[int],
    session_data: Optional[Dict[str, Any]] = None,
):
    """
    List the tokens on load and after each dialog (`tokens-refresh`).
    """
    ### Like the other token callbacks, this is reachable directly via
    ### `/dash/_dash-update-component`, so it must not list tokens for
    ### unauthenticated sessions.
    ### Every signed-in user manages their own tokens (a token holds at most its user's
    ### permissions, intersected when it is used).
    from meerschaum.api.dash.access import resolve_viewer
    viewer = resolve_viewer(session_data)
    if not (viewer.signed_in or viewer.no_auth):
        return (
            ui.empty_state(
                'Sign in to see your tokens', dbc.Button('Sign in', href='/dash/login', color='primary'),
            ),
            dash.no_update,
            [],
        )

    session_id = (session_data or {}).get('session-id', None)
    tokens_table, alerts = get_tokens_table(session_id)
    user = get_user_from_session(session_id) if session_id is not None else None
    register_form = build_tokens_register_input_modal(user)
    if not tokens_table:
        return (
            ui.empty_state('No tokens'),
            register_form,
            alerts,
        )

    return tokens_table, register_form, alerts


@group.callback(
    Output('tokens-register-input-modal', 'is_open'),
    Output('tokens-register-input-modal', 'children', allow_duplicate=True),
    Input('tokens-create-button', 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def create_tokens_button_click(
    n_clicks: Optional[int],
    session_data: Optional[Dict[str, Any]] = None,
):
    """
    Open the tokens registration modal when New token is clicked, with the ordinary form
    (New agent token may have left its own there).
    """
    if not n_clicks:
        raise PreventUpdate

    return True, _register_form(session_data, agent=False)


@group.callback(
    Output('tokens-register-input-modal', 'is_open', allow_duplicate=True),
    Input('tokens-register-cancel-button', 'n_clicks'),
    prevent_initial_call=True,
)
def cancel_new_token(n_clicks: Optional[int]):
    """Close the New token form."""
    if not n_clicks:
        raise PreventUpdate
    return False


def _register_form(session_data: Optional[Dict[str, Any]], agent: bool) -> Any:
    """The New token (or New agent token) form for the session's user, if there is one."""
    from meerschaum.api.dash.access import resolve_viewer
    viewer = resolve_viewer(session_data)
    if not (viewer.signed_in or viewer.no_auth):
        return dash.no_update
    session_id = (session_data or {}).get('session-id', None)
    user = get_user_from_session(session_id) if session_id is not None else None
    return build_tokens_register_input_modal(user, agent=agent)


### The MCP client pickers ("Connect an agent" and the token-created dialog) fill their snippets
### in the browser, which knows the server's public URL.
group.clientside_callback(
    FILL_SNIPPETS_JS,
    Output({'type': 'mcp-url', 'index': MATCH}, 'children'),
    Output({'type': 'mcp-label-0', 'index': MATCH}, 'children'),
    Output({'type': 'mcp-code-0', 'index': MATCH}, 'children'),
    Output({'type': 'mcp-label-1', 'index': MATCH}, 'children'),
    Output({'type': 'mcp-code-1', 'index': MATCH}, 'children'),
    Output({'type': 'mcp-block-1', 'index': MATCH}, 'style'),
    Input({'type': 'mcp-client', 'index': MATCH}, 'value'),
    Input({'type': 'mcp-templates', 'index': MATCH}, 'data'),
    Input({'type': 'mcp-key', 'index': MATCH}, 'data'),
)


@group.callback(
    Output('tokens-mcp-modal', 'is_open'),
    Input('tokens-mcp-button', 'n_clicks'),
    prevent_initial_call=True,
)
def connect_agent_button_click(n_clicks: Optional[int]):
    """
    Open the "Connect an agent" dialog.
    """
    if not n_clicks:
        raise PreventUpdate
    return True


@group.callback(
    Output('tokens-mcp-modal', 'is_open', allow_duplicate=True),
    Output('tokens-register-input-modal', 'is_open', allow_duplicate=True),
    Output('tokens-register-input-modal', 'children', allow_duplicate=True),
    Input('tokens-mcp-new-token-button', 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def new_agent_token_button_click(
    n_clicks: Optional[int],
    session_data: Optional[Dict[str, Any]] = None,
):
    """
    Swap the "Connect an agent" dialog for the New agent token form (read-only scopes).
    """
    if not n_clicks:
        raise PreventUpdate
    return False, True, _register_form(session_data, agent=True)


@group.callback(
    Output("tokens-scopes-checklist-div", 'style'),
    Input("tokens-toggle-scopes-switch", 'value'),
    prevent_initial_call=True,
)
def toggle_token_scopes_checklist(value: bool):
    """
    Toggle the scopes checklist.
    """
    return {'display': 'none'} if value else {}


@group.callback(
    Output('tokens-scopes-checklist', 'value'),
    Output('tokens-deselect-scopes-button', 'children'),
    Input('tokens-deselect-scopes-button', 'n_clicks'),
    State('tokens-deselect-scopes-button', 'children'),
    prevent_initial_call=True,
)
def deselect_scopes_click(n_clicks: Optional[int], name: str):
    """
    Set the value of the scopes checklist to an empty list.
    """
    if not n_clicks:
        raise PreventUpdate

    new_name = 'Select all' if name == 'Deselect all' else 'Deselect all'
    value = (
        []
        if name == 'Deselect all'
        else list(STATIC_CONFIG['tokens']['scopes'])
    )

    return value, new_name


@group.callback(
    Output({'type': 'tokens-scopes-checklist-div', 'index': MATCH}, 'style'),
    Input({'type': 'tokens-toggle-scopes-switch', 'index': MATCH}, 'value'),
    prevent_initial_call=True,
)
def edit_token_toggle_scopes_checklist(value: bool):
    """
    Toggle the scopes checklist of the edit form.
    """
    return {'display': 'none'} if value else {}


@group.callback(
    Output({'type': 'tokens-scopes-checklist', 'index': MATCH}, 'value'),
    Output({'type': 'tokens-deselect-scopes-button', 'index': MATCH}, 'children'),
    Input({'type': 'tokens-deselect-scopes-button', 'index': MATCH}, 'n_clicks'),
    State({'type': 'tokens-deselect-scopes-button', 'index': MATCH}, 'children'),
    prevent_initial_call=True,
)
def edit_token_deselect_scopes_click(n_clicks: Optional[int], name: str):
    """
    Set the value of the scopes checklist to an empty list.
    """
    if not n_clicks:
        raise PreventUpdate

    new_name = 'Select all' if name == 'Deselect all' else 'Deselect all'
    value = (
        []
        if name == 'Deselect all'
        else list(STATIC_CONFIG['tokens']['scopes'])
    )

    return value, new_name


@group.callback(
    Output('tokens-register-input-modal', 'is_open'),
    Output('tokens-register-output-modal', 'is_open'),
    Output('tokens-register-output-modal', 'children'),
    Input('tokens-register-button', 'n_clicks'),
    State('tokens-name-input', 'value'),
    State('tokens-scopes-checklist', 'value'),
    State('tokens-toggle-scopes-switch', 'value'),
    State('tokens-expiration-datepickersingle', 'date'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def register_token_click(
    n_clicks: Optional[int],
    name: str,
    scopes: List[str],
    grant_all_scopes: bool = True,
    expiration: Optional[datetime] = None,
    session_data: Optional[Dict[str, Any]] = None,
):
    """
    Register the token.
    """
    if not n_clicks:
        raise PreventUpdate
    ### A token is its user's: only a signed-in user registers one (whatever the browser sends;
    ### the server intersects its scopes with the user's permissions whenever it is used).
    from meerschaum.api.dash.access import resolve_viewer
    viewer = resolve_viewer(session_data)
    if not viewer.signed_in or not viewer.username:
        raise PreventUpdate

    ### NOTE: `*` is stored literally so that it also grants custom (plugin) scopes
    ###       and scopes which are added later.
    scopes = (
        ['*']
        if grant_all_scopes
        else (scopes or [])
    )
    if not scopes:
        return (
            dash.no_update,
            True,
            [
                dbc.ModalHeader(dbc.ModalTitle(['Failed to create ', html.B(name)])),
                dbc.ModalBody(
                    alert_from_success_tuple((False, "Select at least one scope."))
                ),
                dbc.ModalFooter([
                    dbc.Button(
                        "Close",
                        id='tokens-close-register-output-modal-button',
                    ),
                ]),
            ],
        )

    session_id = (session_data or {}).get('session-id', None)
    token = Token(
        label=(name or None),
        instance=get_api_connector(),
        user=get_user_from_session(session_id),
        scopes=scopes,
        expiration=(datetime.fromisoformat(f"{expiration}") if expiration is not None else None),
    )
    return False, True, build_tokens_register_output_modal(token)


@group.callback(
    Output('tokens-refresh', 'data'),
    Input("tokens-register-output-modal", "is_open"),
    Input({'type': 'tokens-edit-modal', 'index': ALL}, 'is_open'),
    Input({'type': 'tokens-invalidate-modal', 'index': ALL}, 'is_open'),
    Input({'type': 'tokens-delete-modal', 'index': ALL}, 'is_open'),
    State('tokens-refresh', 'data'),
    prevent_initial_call=True,
)
def register_token_modal_close_refresh(
    register_is_open: bool,
    edit_is_open_list,
    invalidate_is_open_list,
    delete_is_open_list,
    refresh: Optional[int],
):
    """
    List the tokens again when the registration, edit, invalidate, or delete modals changes visibility.
    """
    if any(
        edit_is_open_list
        + invalidate_is_open_list
        + delete_is_open_list
    ):
        raise PreventUpdate

    return (refresh or 0) + 1


@group.callback(
    Output('tokens-register-clipboard', 'content'),
    Output('tokens-register-clipboard', 'n_clicks'),
    Output('tokens-register-copy-button', 'children'),
    Input('tokens-register-copy-button', 'n_clicks'),
    State('tokens-register-clipboard', 'n_clicks'),
    State('tokens-register-details', 'data'),
    prevent_initial_call=True,
)
def copy_token_button_click(
    n_clicks: int,
    clipboard_n_clicks: Optional[int],
    details: Optional[Dict[str, str]],
) -> Tuple[str, int, str]:
    """
    Copy every detail shown after registration, including the API key.
    """
    if not n_clicks:
        raise PreventUpdate
    return (
        "\n".join(f"{label}: {value}" for label, value in (details or {}).items()),
        (clipboard_n_clicks or 0) + 1,
        "Copied!",
    )


@group.callback(
    Output('tokens-close-register-output-modal-button', 'disabled'),
    Output('tokens-register-output-modal', 'backdrop'),
    Input('tokens-register-clipboard', 'n_clicks'),
    Input(mcp_component_id(KEY_CLIPBOARD_KIND, ALL), 'n_clicks'),
    prevent_initial_call=True,
)
def enable_close_button(n_clicks, mcp_n_clicks=None):
    """
    Enable the close button once the token has been copied: its details, or an MCP snippet's
    block which carries the API key (no such block exists without a key).
    """
    if not n_clicks and not any(mcp_n_clicks or []):
        raise PreventUpdate
    return False, True


@group.callback(
    Output('tokens-register-output-modal', 'is_open'),
    Input('tokens-close-register-output-modal-button', 'n_clicks'),
    prevent_initial_call=True,
)
def close_register_output_modal(n_clicks: int) -> bool:
    """
    Close the register output modal when the Close button is clicked.
    """
    if not n_clicks:
        raise PreventUpdate
    return False


### Each item of a token's menu opens its dialog.

@group.callback(
    Output({'type': 'tokens-edit-modal', 'index': MATCH}, 'is_open'),
    Input({'type': 'tokens-edit-button', 'index': MATCH}, 'n_clicks'),
    prevent_initial_call=True,
)
def edit_token_button_click(n_clicks: int):
    if not n_clicks:
        raise PreventUpdate
    return True


@group.callback(
    Output({'type': 'tokens-edit-modal', 'index': MATCH}, 'is_open'),
    Output({'type': 'tokens-edit-alerts-div', 'index': MATCH}, 'children'),
    Input({'type': 'tokens-edit-submit-button', 'index': MATCH}, 'n_clicks'),
    State({'type': 'tokens-expiration-datepickersingle', 'index': MATCH}, 'date'),
    State({'type': 'tokens-scopes-checklist', 'index': MATCH}, 'value'),
    State({'type': 'tokens-name-input', 'index': MATCH}, 'value'),
    State({'type': 'tokens-toggle-scopes-switch', 'index': MATCH}, 'value'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def edit_token_submit_button_click(
    n_clicks: int,
    expiration: Optional[datetime],
    scopes: List[str],
    label: str,
    grant_all_scopes: Optional[bool] = None,
    session_store_data: Optional[Dict[str, Any]] = None,
):
    if not n_clicks:
        raise PreventUpdate

    ctx = dash.callback_context.triggered
    if ctx[0]['value'] is None:
        raise PreventUpdate

    component_dict = json.loads(ctx[0]['prop_id'].split('.' + 'n_clicks')[0])
    token_id = component_dict['index']

    allowed, reason = check_token_access(token_id, session_store_data)
    if not allowed:
        return dash.no_update, alert_from_success_tuple((False, reason))

    expiration_date = datetime.fromisoformat(expiration) if expiration is not None else None

    ### NOTE: `*` is stored literally so that it also grants custom (plugin) scopes
    ###       and scopes which are added later.
    token = Token(
        id=token_id,
        label=label,
        expiration=expiration_date,
        scopes=(['*'] if grant_all_scopes else (scopes or [])),
        instance=get_api_connector(),
    )

    success, msg = token.edit(debug=debug)
    if not success:
        return dash.no_update, alert_from_success_tuple((success, msg))

    return False, dash.no_update


@group.callback(
    Output({'type': 'tokens-invalidate-modal', 'index': MATCH}, 'is_open'),
    Input({'type': 'tokens-invalidate-button', 'index': MATCH}, 'n_clicks'),
    prevent_initial_call=True,
)
def invalidate_token_click(n_clicks: int):
    if not n_clicks:
        raise PreventUpdate
    return True


@group.callback(
    Output({'type': 'tokens-delete-modal', 'index': MATCH}, 'is_open'),
    Input({'type': 'tokens-delete-button', 'index': MATCH}, 'n_clicks'),
    prevent_initial_call=True,
)
def delete_token_click(n_clicks: int):
    if not n_clicks:
        raise PreventUpdate
    return True



@group.callback(
    Output({'type': 'tokens-edit-modal', 'index': MATCH}, 'is_open'),
    Output({'type': 'tokens-invalidate-modal', 'index': MATCH}, 'is_open'),
    Output({'type': 'tokens-invalidate-alerts-div', 'index': MATCH}, 'children'),
    Input({'type': 'tokens-invalidate-confirm-button', 'index': MATCH}, 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def invalidate_token_confirm_click(
    n_clicks: int,
    session_store_data: Optional[Dict[str, Any]] = None,
):
    if not n_clicks:
        raise PreventUpdate

    ctx = dash.callback_context.triggered
    if ctx[0]['value'] is None:
        raise PreventUpdate

    component_dict = json.loads(ctx[0]['prop_id'].split('.' + 'n_clicks')[0])
    token_id = component_dict['index']

    allowed, reason = check_token_access(token_id, session_store_data)
    if not allowed:
        return dash.no_update, dash.no_update, alert_from_success_tuple((False, reason))

    token = Token(
        id=token_id,
        instance=get_api_connector(),
    )

    success, msg = token.invalidate(debug=debug)
    if not success:
        return dash.no_update, dash.no_update, alert_from_success_tuple((success, msg))

    return False, False, dash.no_update


@group.callback(
    Output({'type': 'tokens-edit-modal', 'index': MATCH}, 'is_open'),
    Output({'type': 'tokens-delete-modal', 'index': MATCH}, 'is_open'),
    Output({'type': 'tokens-delete-alerts-div', 'index': MATCH}, 'children'),
    Input({'type': 'tokens-delete-confirm-button', 'index': MATCH}, 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def delete_token_confirm_click(
    n_clicks: int,
    session_store_data: Optional[Dict[str, Any]] = None,
):
    if not n_clicks:
        raise PreventUpdate

    ctx = dash.callback_context.triggered
    if ctx[0]['value'] is None:
        raise PreventUpdate

    component_dict = json.loads(ctx[0]['prop_id'].split('.' + 'n_clicks')[0])
    token_id = component_dict['index']

    allowed, reason = check_token_access(token_id, session_store_data)
    if not allowed:
        return dash.no_update, dash.no_update, alert_from_success_tuple((False, reason))

    token = Token(
        id=token_id,
        instance=get_api_connector(),
    )

    success, msg = token.delete(debug=debug)
    if not success:
        return dash.no_update, dash.no_update, alert_from_success_tuple((success, msg))

    return False, False, []
