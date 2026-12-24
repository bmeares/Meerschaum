#! /usr/bin/env python3
# vim:fenc=utf-8

"""
The Settings page: the signed-in user's password and this browser's theme.
"""

import dash_bootstrap_components as dbc
import dash.html as html
from meerschaum.api.dash import ui
from meerschaum.plugins import web_page


### The user menu's Settings, under the console's top navigation. `/dash/settings` opens it too
### (`callbacks/dashboard.py`); `password-reset` is its public path.
@web_page('password-reset', login_required=True, page_group='Settings', navbar=True)
def page_layout():
    """
    Return the layout for the Settings page.
    """
    from meerschaum.api.dash.components import build_theme_choice

    def password_field(label, input_id):
        return ui.field(label, dbc.Input(
            type='password', id=input_id, autoComplete='new-password',
        ), input_id)

    return ui.page('Settings', [
        ui.section('Password', html.Div(
            [
                password_field('New password', 'password-reset-input'),
                password_field('Confirm password', 'password-reset-confirm-input'),
                dbc.Button('Save password', id='password-reset-button', color='primary', disabled=True),
                html.Div(id='password-reset-alert-div', role='alert'),
            ],
            className='mrsm-panel settings-password',
        )),
        ui.section('Theme', build_theme_choice(), className='settings-theme'),
    ], narrow=True, class_name='settings-page')
