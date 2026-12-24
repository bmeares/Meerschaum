#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The console's login page, built per request (`layout(pathname, href)`):

- while the API's user store has no users, **Create admin account** (the first account is an
  administrator: `meerschaum.api.dash.registration.create_first_admin`);
- otherwise the login form, with **Create account** when self-registration is on
  (`api:permissions:registration:users`, off by default).
"""

from __future__ import annotations

from meerschaum.api import endpoints, CHECK_UPDATE
from meerschaum.api.dash.accounts import build_account_card, build_account_input
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.utils.typing import Any, Optional
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc

dash_endpoint = endpoints['dash']


def build_login_form(registration: bool = False) -> Any:
    """The username and password, Sign in, and Create account when visitors may register."""
    return build_account_card('Meerschaum', [
        build_account_input('Username', 'username-input', type='text', autoComplete='username',
                            autoFocus=True),
        build_account_input('Password', 'password-input', type='password',
                            autoComplete='current-password'),
        dbc.Button('Sign in', id='login-button', n_clicks=0, color='primary'),
        ### Below the button: a refused login moves nothing the visitor is about to use again.
        html.Div(id='login-alert-div', role='alert'),
        html.Div(
            (
                [dcc.Link('Create account', href=(dash_endpoint + '/register'), refresh=False,
                          id='login-register-link')]
                if registration else []
            ),
            id='registration-div',
        ),
    ], id='login-container')


def build_first_admin_form() -> Any:
    """The first account of an instance without users: an administrator."""
    return build_account_card('Create admin account', [
        build_account_input('Username', 'first-admin-username', autoComplete='username', autoFocus=True),
        build_account_input('Password', 'first-admin-password', type='password',
                            autoComplete='new-password'),
        build_account_input('Confirm password', 'first-admin-confirm', type='password',
                            autoComplete='new-password'),
        build_account_input('Email', 'first-admin-email', type='email', placeholder='Optional',
                            autoComplete='email'),
        dbc.Button('Create admin account', id='first-admin-button', n_clicks=0, color='primary'),
        html.Div(id='first-admin-alert', role='alert'),
    ], title_id='first-admin-title', id='first-admin-container')


def layout(pathname: Optional[str] = None, href: Optional[str] = None) -> Any:
    """The login page: Create admin account on an instance without users, else the login form."""
    from meerschaum.api.dash.registration import first_run, self_registration_open
    return html.Div([
        dcc.Location(id='location-login', refresh=True),
        build_first_admin_form() if first_run() else build_login_form(self_registration_open()),
    ])
