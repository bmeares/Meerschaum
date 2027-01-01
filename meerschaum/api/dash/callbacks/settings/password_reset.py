#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Define the callbacks for the password reset page.
"""

import dash
from dash.exceptions import PreventUpdate
from dash.dependencies import Input, Output, State
import dash_bootstrap_components as dbc

from meerschaum.core.User import User
from meerschaum._internal.static import STATIC_CONFIG
from meerschaum.api import get_api_connector, debug
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.sessions import get_username_from_session
from meerschaum.api.dash.passwords import validate_password

group = CallbackGroup()


@group.callback(
    Output('password-reset-alert-div', 'children'),
    Input('password-reset-button', 'n_clicks'),
    State('password-reset-input', 'value',),
    State('password-reset-confirm-input', 'value'),
    State('session-store', 'data'),
)
def password_reset_button_click(
    n_clicks,
    new_password_value,
    confirm_password_value,
    session_store_data,
):
    """
    Attempt the password reset with the form data.
    """
    if not n_clicks:
        raise PreventUpdate

    session_id = session_store_data.get('session-id', None)
    username = get_username_from_session(session_id)
    if not username:
        return alert_from_success_tuple(
            (False, "Invalid session. Are you logged in correctly?")
        )

    ### An untouched input is `None`, which `validate_password` reads as "no confirmation asked".
    valid, message = validate_password(new_password_value, confirm_password_value or '')
    if not valid:
        return alert_from_success_tuple((valid, message))

    instance_connector = get_api_connector()
    user = User(username, new_password_value, instance=instance_connector)
    success, msg = instance_connector.edit_user(user, debug=debug)
    return alert_from_success_tuple((success, msg))


@group.callback(
    Output('password-reset-input', 'valid'),
    Output('password-reset-input', 'invalid'),
    Input('password-reset-input', 'value'),
)
def validate_new_password(new_password_value):
    if not new_password_value:
        return False, False

    valid = (len(new_password_value) >= STATIC_CONFIG['users']['min_password_length'])
    return valid, not valid
 

@group.callback(
    Output("password-reset-confirm-input", "valid"),
    Output("password-reset-confirm-input", "invalid"),
    Output("password-reset-button", 'disabled'),
    Input("password-reset-confirm-input", "value"),
    Input("password-reset-input", "value"),
)
def validate_new_passwords_match(confirm_password_value, new_password_value):
    valid, _ = validate_password(new_password_value, confirm_password_value or '')
    mismatched = bool(confirm_password_value) and confirm_password_value != new_password_value
    return valid, mismatched, not valid
