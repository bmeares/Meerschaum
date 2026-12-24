#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Create an account (`/dash/register`), built per request: the form while accounts may be created
(self-registration is on, or the instance has no users yet: the first account is an
administrator), else **Registration is closed** with Sign in.
"""

from meerschaum.api import CHECK_UPDATE
import dash_bootstrap_components as dbc
from meerschaum._internal.static import STATIC_CONFIG
from meerschaum.api.dash.accounts import build_account_card, build_account_input
from meerschaum.utils.packages import import_html
html = import_html(check_update=CHECK_UPDATE)


def build_form(first_admin: bool = False):
    """The registration form (`first_admin`: the instance's first account, an administrator)."""
    def field(label, input_id, feedback, **kwargs):
        control = build_account_input(label, input_id, **kwargs)
        control.children.append(dbc.FormFeedback(feedback, type='invalid'))
        return control

    minimum = STATIC_CONFIG['users']['min_password_length']
    title = 'Create admin account' if first_admin else 'Create account'
    return build_account_card(title, [
        field('Username', 'register-username-input', 'Username is unavailable.', type='text',
              autoComplete='username', autoFocus=True),
        field('Password', 'register-password-input', f'Use at least {minimum} characters.',
              type='password', value='', autoComplete='new-password'),
        field('Email', 'register-email-input', 'Enter a valid email address.', type='email',
              placeholder='Optional', autoComplete='email'),
        dbc.Button(title, id='register-button', color='primary'),
        html.Div(id='register-alert-div', role='alert'),
    ], title_id='register-title')


def build_closed():
    """Registration is closed: a short title and Sign in."""
    return build_account_card(
        'Registration is closed',
        [dbc.Button('Sign in', href='/dash/login', color='primary')],
        title_id='register-closed',
    )


def layout(pathname=None, href=None):
    """The form, or Registration is closed."""
    from meerschaum.api.dash.registration import first_run, self_registration_open
    first_admin = first_run()
    return (
        build_form(first_admin=first_admin)
        if (first_admin or self_registration_open())
        else build_closed()
    )
