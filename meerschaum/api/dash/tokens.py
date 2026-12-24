#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Dash utility functions for constructing tokens components.
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta
from typing import Any, List, Optional

import meerschaum as mrsm
from meerschaum.api import debug, CHECK_UPDATE, get_api_connector
from meerschaum.api.dash import ui
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.sessions import get_user_from_session
from meerschaum.utils.typing import SuccessTuple, Tuple
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.utils.misc import interval_str
from meerschaum.utils.dtypes import value_is_null, round_time
from meerschaum._internal.static import STATIC_CONFIG
from meerschaum.core import Token
from meerschaum.utils.daemon import get_new_daemon_name
dcc, html = import_dcc(check_update=CHECK_UPDATE), import_html(check_update=CHECK_UPDATE)
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)


def check_token_access(
    token_id: str,
    session_store_data: Optional[dict] = None,
) -> SuccessTuple:
    """
    Return whether a session may modify the token `token_id`.

    Mirrors the ownership rule enforced by the REST routes
    (`meerschaum.api.routes._tokens`): a token belongs to the user who created
    it, and only that user or an admin may edit, invalidate, or delete it.

    The token-management callbacks are reachable directly via
    `/dash/_dash-update-component` with an arbitrary token ID, so this must be
    checked in the callback rather than relied upon from the rendered page.

    Parameters
    ----------
    token_id: str
        The token ID taken from the triggering component's `index`.

    session_store_data: Optional[dict], default None
        The `session-store` component's `data` dict.

    Returns
    -------
    A `SuccessTuple` indicating whether the operation may proceed.
    """
    import uuid
    from meerschaum.utils.misc import is_uuid
    from meerschaum.api import no_auth
    from meerschaum.api.dash.access import resolve_viewer

    viewer = resolve_viewer(session_store_data)
    if not (viewer.signed_in or viewer.no_auth):
        return False, "You are not authenticated."

    if not is_uuid(token_id):
        return False, "Invalid token ID."

    conn = get_api_connector()
    token_model = conn.get_token_model(uuid.UUID(str(token_id)))
    if token_model is None:
        return False, "Token does not exist."

    ### Under `--no-auth`, the session has no real user (`get_user_from_session`
    ### returns `None`), so ownership cannot (and need not) be enforced.
    if no_auth:
        return True, "Success"

    session_id = (session_store_data or {}).get('session-id', None)
    user = get_user_from_session(session_id)
    user_id = conn.get_user_id(user, debug=debug) if user is not None else None

    if token_model.user_id and token_model.user_id != user_id:
        if user is None or conn.get_user_type(user, debug=debug) != 'admin':
            return False, "Cannot modify another user's token."

    return True, "Success"


def get_tokens_table(session_id: Optional[str] = None) -> Tuple[Any, List[dbc.Alert]]:
    """
    Return the table of the session user's tokens (or an empty list) and any alerts.
    """
    conn = get_api_connector()
    user = get_user_from_session(session_id) if session_id is not None else None
    alerts = []
    try:
        tokens = conn.get_tokens(user=user, debug=debug)
    except Exception as e:
        tokens = []
        alerts = [alert_from_success_tuple((False, f"Failed to fetch tokens from '{conn}':\n{e}"))]

    if not tokens:
        return tokens, alerts

    rows = [
        html.Tr([
            html.Td(str(token.label)),
            ui.cell('Status', build_token_status(token)),
            ui.cell('Expires', build_token_time(token.expiration, 'Never')),
            ui.cell('Created', build_token_time(token.creation)),
            ui.cell('Client ID', html.Code(str(token.id))),
            html.Td(
                [
                    build_token_menu(token),
                    build_edit_token_modal(token),
                    build_confirm_token_modal(token, 'invalidate'),
                    build_confirm_token_modal(token, 'delete'),
                ],
                className='mrsm-cell-actions',
            ),
        ])
        for token in tokens
    ]
    header = ['Label', 'Status', 'Expires', 'Created', 'Client ID',
              html.Span('Actions', className='visually-hidden')]
    return ui.table(header, rows, className='mrsm-table-list', id='tokens-table'), alerts


def build_token_status(token: Token) -> Any:
    """Whether the token still works: Valid, Expired or Invalidated."""
    if not token.is_valid:
        return ui.status('stopped', 'Invalidated')
    if not value_is_null(str(token.expiration)) and token.expiration <= datetime.now(timezone.utc):
        return ui.status('stopped', 'Expired')
    return ui.status('ok', 'Valid')


def build_token_time(timestamp: Any, missing: Optional[str] = None) -> Any:
    """A token's creation or expiration relative to now, with the full time in its `title`."""
    if value_is_null(str(timestamp)):
        return missing
    text = interval_str(timestamp - datetime.now(timezone.utc), round_unit=True)
    return html.Span(text, title=timestamp.isoformat(sep=' ', timespec='seconds'))


def build_token_menu(token: Token) -> Any:
    """The `⋮` menu of a token's row: Edit and Invalidate while it is valid, and Delete."""
    def item(label: str, kind: str, **kwargs: Any) -> Any:
        return dbc.DropdownMenuItem(label, id={'type': kind, 'index': str(token.id)}, **kwargs)

    return ui.row_menu(
        ([
            item('Edit', 'tokens-edit-button'),
            item('Invalidate', 'tokens-invalidate-button'),
            dbc.DropdownMenuItem(divider=True),
        ] if token.is_valid else [])
        + [item('Delete', 'tokens-delete-button', class_name='text-danger')],
        label=f'Actions for {token.label}',
        id={'type': 'tokens-context-button', 'index': str(token.id)},
    )


#: The label of the token forms' switch that stores the literal scope `*`.
GRANT_ALL_SCOPES_LABEL: str = "Grant all scopes, including custom and future ones"


def build_token_form(
    label: Optional[str] = None,
    expiration: Any = None,
    min_date_allowed: Any = None,
    grant_all: bool = True,
    scopes: Optional[List[str]] = None,
    token_id: Optional[str] = None,
) -> dbc.Form:
    """
    The fields of the New token and Edit token forms: Name and Expiration (side by side, stacked
    on phones), the "Grant all scopes" switch, and the scopes to grant instead (hidden while the
    switch is on). With `token_id`, the components' IDs are those of that token's Edit form
    (`{'type': ..., 'index': token_id}`), else the New token form's.
    """
    def cid(kind: str) -> Any:
        return kind if token_id is None else {'type': kind, 'index': str(token_id)}

    def label_for(text: str, kind: str) -> Any:
        return dbc.Label(
            text, class_name='mrsm-field-label', **({'html_for': kind} if token_id is None else {})
        )

    return dbc.Form([
        dbc.Row(
            [
                dbc.Col(
                    [
                        label_for('Name', 'tokens-name-input'),
                        dbc.Input(
                            value=label,
                            autoComplete='off',
                            id=cid('tokens-name-input'),
                        ),
                    ],
                    xs=12,
                    md=6,
                ),
                dbc.Col(
                    [
                        dbc.Label('Expiration', class_name='mrsm-field-label'),
                        dcc.DatePickerSingle(
                            date=expiration,
                            clearable=True,
                            min_date_allowed=min_date_allowed,
                            display_format="YYYY-MM-DD",
                            id=cid('tokens-expiration-datepickersingle'),
                        ),
                    ],
                    xs=12,
                    md=6,
                    class_name='tokens-expiration',
                ),
            ],
            class_name='g-3 tokens-form-row',
        ),
        dbc.Switch(
            id=cid('tokens-toggle-scopes-switch'),
            label=GRANT_ALL_SCOPES_LABEL,
            value=grant_all,
            class_name='tokens-grant-all',
        ),
        html.Div(
            [
                html.Div(
                    [
                        dbc.Label('Scopes', class_name='mrsm-field-label mb-0'),
                        dbc.Button(
                            "Deselect all",
                            size='sm',
                            color='link',
                            id=cid('tokens-deselect-scopes-button'),
                            class_name='tokens-deselect-scopes',
                        ),
                    ],
                    className='tokens-scopes-header',
                ),
                dbc.Checklist(
                    options=[
                        {"label": scope, "value": scope}
                        for scope in STATIC_CONFIG['tokens']['scopes']
                    ],
                    value=list(scopes or []),
                    id=cid('tokens-scopes-checklist'),
                    class_name='tokens-scopes-checklist',
                ),
            ],
            id=cid('tokens-scopes-checklist-div'),
            className='tokens-scopes',
            style=({'display': 'none'} if grant_all else {}),
        ),
    ], class_name='tokens-form')


def build_edit_token_modal(token: Token) -> dbc.Modal:
    """
    Return the Modal for editing the token.
    """
    ### A literal `*` grants every scope, so show the switch on and the checklist hidden.
    grants_all_scopes = '*' in (token.scopes or [])
    form = (
        build_token_form(
            label=str(token.label),
            expiration=(
                token.expiration.to_pydatetime()
                if hasattr(token.expiration, 'to_pydatetime')
                else token.expiration
            ),
            min_date_allowed=datetime.today().date(),
            grant_all=grants_all_scopes,
            scopes=(
                list(STATIC_CONFIG['tokens']['scopes'])
                if grants_all_scopes
                else list(token.scopes or [])
            ),
            token_id=str(token.id),
        )
        if token.is_valid
        else html.Div(id={'type': 'tokens-scopes-checklist-div', 'index': str(token.id)})
    )
    return dbc.Modal(
        [
            dbc.ModalHeader(dbc.ModalTitle(["Edit token ", html.B(str(token.label))])),
            dbc.ModalBody([
                html.Div(id={'type': 'tokens-edit-alerts-div', 'index': str(token.id)}),
                form,
            ]),
            dbc.ModalFooter(dbc.Button(
                'Save',
                color='primary',
                id={'type': 'tokens-edit-submit-button', 'index': str(token.id)},
            )),
        ],
        size='lg',
        fullscreen='sm-down',
        scrollable=True,
        is_open=False,
        class_name='tokens-modal',
        id={'type': 'tokens-edit-modal', 'index': str(token.id)},
    )


def build_confirm_token_modal(token: Token, action: str) -> dbc.Modal:
    """
    Return the dialog which confirms an `action` on the token: `invalidate` or `delete`.
    """
    def cid(part: str) -> Any:
        return {'type': f'tokens-{action}-{part}', 'index': str(token.id)}

    label = action.capitalize()
    return dbc.Modal(
        [
            dbc.ModalHeader(dbc.ModalTitle([f'{label} token ', html.B(str(token.label)), '?'])),
            dbc.ModalBody([
                html.Div(id=cid('alerts-div')),
                'This cannot be undone.',
            ]),
            dbc.ModalFooter(dbc.Button(label, color='danger', id=cid('confirm-button'))),
        ],
        is_open=False,
        class_name='tokens-modal',
        id=cid('modal'),
    )


def default_token_scopes(user: Optional[mrsm.core.User] = None) -> Tuple[bool, List[str]]:
    """
    Return `(grant_all, scopes)`: where the New token form starts. "Grant all scopes" (`*`) is on
    for an administrator or a holder of `*` (and under `--no-auth`); anyone else starts from
    their own scopes, since a token carries at most its owner's.
    """
    all_scopes = list(STATIC_CONFIG['tokens']['scopes'])
    if user is None:
        return True, all_scopes
    ### Their effective permissions (their role's, or their own list): a token holds no more.
    from meerschaum.api.dash.access import viewer_for
    try:
        viewer = viewer_for(str(user.username))
    except Exception:
        return False, []
    if viewer.is_admin or viewer.no_auth or '*' in viewer.permissions:
        return True, all_scopes
    return False, [scope for scope in all_scopes if scope in viewer.permissions]


def build_tokens_register_input_modal(
    user: Optional[mrsm.core.User] = None,
    agent: bool = False,
) -> dbc.Modal:
    """
    Return the layout for the tokens register input modal (for `user`, the session's user).
    With `agent`, the form starts as an AI agent's token: the label `agent` and the read-only
    scopes of `meerschaum.api.dash.mcp_details.AGENT_TOKEN_SCOPES` the user holds.
    """
    grant_all, own_scopes = default_token_scopes(user)
    label = get_new_daemon_name()
    title = "New token"
    if agent:
        from meerschaum.api.dash.mcp_details import agent_token_scopes, AGENT_TOKEN_LABEL
        grant_all, own_scopes = False, agent_token_scopes(own_scopes)
        label, title = AGENT_TOKEN_LABEL, "New agent token"
    now = datetime.now(timezone.utc)
    default_expiration_days = mrsm.get_config(
        'api', 'tokens', 'default_expiration_days',
    ) or 366
    default_expiration = round_time(
        now + timedelta(days=default_expiration_days),
        timedelta(days=1),
    )
    min_date_allowed = round_time(now + timedelta(days=1), timedelta(days=1))

    return [
        dbc.ModalHeader(dbc.ModalTitle(title)),
        dbc.ModalBody(
            build_token_form(
                label=label,
                expiration=default_expiration,
                min_date_allowed=min_date_allowed,
                grant_all=grant_all,
                scopes=own_scopes,
            ),
        ),
        dbc.ModalFooter([
            dbc.Button('Cancel', color='secondary', id='tokens-register-cancel-button'),
            dbc.Button('Create token', color='primary', id='tokens-register-button'),
        ]),
    ]


def token_registration_details(token: Token) -> dict[str, str]:
    """The details shown once when a token is created, also used by Copy token details."""
    user = token.user
    return {
        'Label': str(token.label),
        'Client ID': str(token.id),
        'Client Secret': str(token.secret),
        'API Key': token.get_api_key(),
        'Expiration': token.expiration.isoformat() if token.expiration is not None else 'Does not expire',
        'Scopes': ' '.join(token.scopes),
        'User': user.username if user is not None else '',
    }


def build_register_table_from_token(token: Token, details=None) -> Any:
    """Return a table with the token's metadata."""
    details = token_registration_details(token) if details is None else details
    ids = {'Client ID': 'token-id-pre', 'Client Secret': 'token-secret-pre'}
    rows = [
        html.Tr([
            html.Th(label, scope='row'),
            html.Td(
                value if label in ('Scopes', 'User') or (label == 'Expiration' and token.expiration is None)
                else html.Pre(value, **({'id': ids[label]} if label in ids else {}))
            ),
        ])
        for label, value in details.items() if label != 'Label'
    ]
    return ui.table(None, rows, id='tokens-register-table')


def build_tokens_register_output_modal(token: Token) -> List[Any]:
    """
    Return the layout for the tokens register output modal.
    """
    success, msg = token.register(debug=debug)
    details = token_registration_details(token) if success else {}
    ### The API key exists only now: inline it in each client's MCP configuration.
    from meerschaum.api.dash.mcp_details import mcp_is_served, build_mcp_client_picker
    mcp_children = (
        [
            html.Div(
                [
                    html.H3('Connect an agent'),
                    build_mcp_client_picker('registered', api_key=details.get('API Key')),
                ],
                className='mcp-details-registered',
            ),
        ]
        if success and mcp_is_served()
        else []
    )
    body_children = (
        [
            dbc.Alert(
                [
                    html.Span('The secret and API key are shown only once.'),
                    dbc.Button('Copy token details', id='tokens-register-copy-button', color='primary'),
                    ### The button's callback copies through it.
                    dcc.Clipboard(id='tokens-register-clipboard', className='d-none'),
                ],
                color='warning',
                class_name='tokens-once',
            ),
            build_register_table_from_token(token, details),
            dcc.Store(id='tokens-register-details', data=details),
        ] + mcp_children
        if success
        else alert_from_success_tuple((False, msg))
    )
    title = [html.B(str(token.label)), ' is ready'] if success else ['Failed to create ', html.B(str(token.label))]
    return [
        dbc.ModalHeader(dbc.ModalTitle(title), close_button=False),
        dbc.ModalBody(body_children),
        dbc.ModalFooter([
            dbc.Button(
                'Close',
                color='secondary',
                id='tokens-close-register-output-modal-button',
                disabled=success,
            ),
        ]),
    ]
